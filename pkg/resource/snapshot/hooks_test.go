// Copyright Amazon.com Inc. or its affiliates. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"). You may
// not use this file except in compliance with the License. A copy of the
// License is located at
//
//     http://aws.amazon.com/apache2.0/
//
// or in the "license" file accompanying this file. This file is distributed
// on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
// express or implied. See the License for the specific language governing
// permissions and limitations under the License.

package snapshot

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	ackv1alpha1 "github.com/aws-controllers-k8s/runtime/apis/core/v1alpha1"
	ackcompare "github.com/aws-controllers-k8s/runtime/pkg/compare"
	ackmetrics "github.com/aws-controllers-k8s/runtime/pkg/metrics"
	ackrequeue "github.com/aws-controllers-k8s/runtime/pkg/requeue"
	"github.com/aws/aws-sdk-go-v2/aws"
	svcsdk "github.com/aws/aws-sdk-go-v2/service/fsx"
	svcsdktypes "github.com/aws/aws-sdk-go-v2/service/fsx/types"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	svcapitypes "github.com/aws-controllers-k8s/fsx-controller/apis/v1alpha1"
)

const (
	testSnapshotID  = "fsvolsnap-0123456789abcdef0"
	testSnapshotARN = "arn:aws:fsx:us-west-2:123456789012:snapshot/fsvol-0123456789abcdef0/fsvolsnap-0123456789abcdef0"
)

func deltaAt(paths ...string) *ackcompare.Delta {
	delta := ackcompare.NewDelta()
	for _, p := range paths {
		delta.Add(p, nil, nil)
	}
	return delta
}

func tagList(kv ...string) []*svcapitypes.Tag {
	var out []*svcapitypes.Tag
	for i := 0; i+1 < len(kv); i += 2 {
		out = append(out, &svcapitypes.Tag{Key: aws.String(kv[i]), Value: aws.String(kv[i+1])})
	}
	return out
}

func newSnapshot(spec svcapitypes.SnapshotSpec, lifecycle string) *resource {
	arn := ackv1alpha1.AWSResourceName(testSnapshotARN)
	return &resource{ko: &svcapitypes.Snapshot{
		Spec: spec,
		Status: svcapitypes.SnapshotStatus{
			ID:                  aws.String(testSnapshotID),
			ACKResourceMetadata: &ackv1alpha1.ResourceMetadata{ARN: &arn},
			Lifecycle:           aws.String(lifecycle),
		},
	}}
}

// fakeFSx records the X-Amz-Target of every call. UpdateSnapshot is answered
// with the old Name and the real VolumeId (as FSx does) and CreateSnapshot
// without VolumeId (as FSx does); every other call gets `{}`.
type fakeFSx struct {
	mu    sync.Mutex
	calls []string
}

func (f *fakeFSx) handler(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	target := r.Header.Get("X-Amz-Target")
	op := target[strings.LastIndex(target, ".")+1:]
	f.calls = append(f.calls, op)
	f.mu.Unlock()
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	body := "{}"
	if op == "UpdateSnapshot" {
		body = `{"Snapshot":{"SnapshotId":"` + testSnapshotID + `","Name":"old-name","VolumeId":"` + testVolumeID + `","Lifecycle":"AVAILABLE"}}`
	}
	if op == "CreateSnapshot" {
		body = `{"Snapshot":{"SnapshotId":"` + testSnapshotID + `","Name":"snap","Lifecycle":"PENDING","ResourceARN":"` + testSnapshotARN + `"}}`
	}
	_, _ = w.Write([]byte(body))
}

func newTestManager(t *testing.T) (*resourceManager, *fakeFSx) {
	t.Helper()
	fake := &fakeFSx{}
	srv := httptest.NewServer(http.HandlerFunc(fake.handler))
	t.Cleanup(srv.Close)
	client := svcsdk.New(svcsdk.Options{
		Region:       "us-west-2",
		BaseEndpoint: aws.String(srv.URL),
		Credentials:  aws.AnonymousCredentials{},
		HTTPClient:   srv.Client(),
	})
	return &resourceManager{sdkapi: client, metrics: ackmetrics.NewMetrics("fsx")}, fake
}

func TestSdkUpdateTagsOnly(t *testing.T) {
	rm, fake := newTestManager(t)
	latest := newSnapshot(svcapitypes.SnapshotSpec{
		Name: aws.String("snap"),
		Tags: tagList("a", "initial", "b", "second"),
	}, "AVAILABLE")
	desired := newSnapshot(svcapitypes.SnapshotSpec{
		Name: aws.String("snap"),
		Tags: tagList("a", "updated", "c", "new"),
	}, "AVAILABLE")

	updated, err := rm.sdkUpdate(context.Background(), desired, latest, deltaAt("Spec.Tags"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if updated != desired {
		t.Errorf("expected desired to be returned")
	}
	if got := strings.Join(fake.calls, ","); got != "UntagResource,TagResource" {
		t.Errorf("calls = %q, want UntagResource,TagResource", got)
	}
}

func TestSdkUpdateNameOnly(t *testing.T) {
	rm, fake := newTestManager(t)
	latest := newSnapshot(svcapitypes.SnapshotSpec{
		Name: aws.String("old-name"),
		Tags: tagList("a", "1"),
	}, "AVAILABLE")
	desired := newSnapshot(svcapitypes.SnapshotSpec{
		Name: aws.String("new-name"),
		Tags: tagList("a", "1"),
	}, "AVAILABLE")

	updated, err := rm.sdkUpdate(context.Background(), desired, latest, deltaAt("Spec.Name"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := strings.Join(fake.calls, ","); got != "UpdateSnapshot" {
		t.Errorf("calls = %q, want UpdateSnapshot", got)
	}
	// The Update response reports the old Name; desired's must be kept.
	if got := aws.ToString(updated.ko.Spec.Name); got != "new-name" {
		t.Errorf("returned name = %q, want new-name", got)
	}
}

const testVolumeID = "fsvol-0123456789abcdef0"

func TestSdkCreateKeepsVolumeID(t *testing.T) {
	rm, _ := newTestManager(t)
	desired := &resource{ko: &svcapitypes.Snapshot{Spec: svcapitypes.SnapshotSpec{
		Name:     aws.String("snap"),
		VolumeID: aws.String(testVolumeID),
	}}}

	created, err := rm.sdkCreate(context.Background(), desired)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// The Create response omits VolumeId; desired's must be kept.
	if got := aws.ToString(created.ko.Spec.VolumeID); got != testVolumeID {
		t.Errorf("volumeID = %q, want %q", got, testVolumeID)
	}
	if got := aws.ToString(created.ko.Status.ID); got != testSnapshotID {
		t.Errorf("status.id = %q, want %q", got, testSnapshotID)
	}
}

func TestSdkUpdateTakesResponseVolumeID(t *testing.T) {
	rm, _ := newTestManager(t)
	// A stale or wrong spec volumeID that differs from the response's
	// (the community#3097 drift case).
	latest := newSnapshot(svcapitypes.SnapshotSpec{
		Name:     aws.String("old-name"),
		VolumeID: aws.String("fsvol-0fedcba9876543210"),
	}, "AVAILABLE")
	desired := newSnapshot(svcapitypes.SnapshotSpec{
		Name:     aws.String("new-name"),
		VolumeID: aws.String("fsvol-0fedcba9876543210"),
	}, "AVAILABLE")

	updated, err := rm.sdkUpdate(context.Background(), desired, latest, deltaAt("Spec.Name"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// The Update response carries the real VolumeId; the spec takes it.
	if got := aws.ToString(updated.ko.Spec.VolumeID); got != testVolumeID {
		t.Errorf("volumeID = %q, want %q (from the UpdateSnapshot response)", got, testVolumeID)
	}
}

func TestSdkUpdateNameAndTags(t *testing.T) {
	rm, fake := newTestManager(t)
	latest := newSnapshot(svcapitypes.SnapshotSpec{
		Name: aws.String("old-name"),
		Tags: tagList("a", "1", "b", "1"),
	}, "AVAILABLE")
	desired := newSnapshot(svcapitypes.SnapshotSpec{
		Name: aws.String("new-name"),
		Tags: tagList("a", "2"),
	}, "AVAILABLE")

	if _, err := rm.sdkUpdate(
		context.Background(), desired, latest, deltaAt("Spec.Tags", "Spec.Name"),
	); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := strings.Join(fake.calls, ","); got != "UntagResource,TagResource,UpdateSnapshot" {
		t.Errorf("calls = %q, want UntagResource,TagResource,UpdateSnapshot", got)
	}
}

func TestSdkUpdateNameHeldWhilePending(t *testing.T) {
	rm, fake := newTestManager(t)
	latest := newSnapshot(svcapitypes.SnapshotSpec{
		Name: aws.String("old-name"),
		Tags: tagList("a", "1", "b", "1"),
	}, "PENDING")
	desired := newSnapshot(svcapitypes.SnapshotSpec{
		Name: aws.String("new-name"),
		Tags: tagList("a", "2"),
	}, "PENDING")

	_, err := rm.sdkUpdate(
		context.Background(), desired, latest, deltaAt("Spec.Tags", "Spec.Name"),
	)
	var requeue *ackrequeue.RequeueNeededAfter
	if !errors.As(err, &requeue) {
		t.Fatalf("error is %T, want *ackrequeue.RequeueNeededAfter: %v", err, err)
	}
	if !strings.Contains(err.Error(), "waiting to update") {
		t.Errorf("error %q is not from the updateable guard", err.Error())
	}
	// Tags still sync before the guard; UpdateSnapshot waits for AVAILABLE.
	if got := strings.Join(fake.calls, ","); got != "UntagResource,TagResource" {
		t.Errorf("calls = %q, want UntagResource,TagResource", got)
	}
}

func TestSdkUpdateNameWhileFailed(t *testing.T) {
	rm, fake := newTestManager(t)
	latest := newSnapshot(svcapitypes.SnapshotSpec{
		Name: aws.String("old-name"),
	}, "FAILED")
	desired := newSnapshot(svcapitypes.SnapshotSpec{
		Name: aws.String("new-name"),
	}, "FAILED")

	// FAILED is final, so the updateable guard lets UpdateSnapshot through.
	if _, err := rm.sdkUpdate(context.Background(), desired, latest, deltaAt("Spec.Name")); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := strings.Join(fake.calls, ","); got != "UpdateSnapshot" {
		t.Errorf("calls = %q, want UpdateSnapshot", got)
	}
}

func TestSdkDeleteAllowedWhileFailed(t *testing.T) {
	rm, fake := newTestManager(t)
	r := newSnapshot(svcapitypes.SnapshotSpec{Name: aws.String("snap")}, "FAILED")

	_, err := rm.sdkDelete(context.Background(), r)
	var requeue *ackrequeue.RequeueNeededAfter
	if !errors.As(err, &requeue) {
		t.Fatalf("error is %T, want *ackrequeue.RequeueNeededAfter: %v", err, err)
	}
	// The requeue must come from the post-delete hook, not the deletable guard.
	if strings.Contains(err.Error(), "waiting to delete") {
		t.Errorf("error %q is from the deletable guard", err.Error())
	}
	if got := strings.Join(fake.calls, ","); got != "DeleteSnapshot" {
		t.Errorf("calls = %q, want DeleteSnapshot", got)
	}
	// The fake returns `{}`, so the lifecycle falls back to DELETING.
	if got := aws.ToString(r.ko.Status.Lifecycle); got != "DELETING" {
		t.Errorf("lifecycle = %q, want DELETING", got)
	}
}

// A lifecycle outside the old allow-list (e.g. one FSx adds later) is not
// held by the deletable guard: only DELETING is.
func TestSdkDeleteAllowedInUnknownLifecycle(t *testing.T) {
	rm, fake := newTestManager(t)
	r := newSnapshot(svcapitypes.SnapshotSpec{Name: aws.String("snap")}, "SOME_FUTURE_STATE")

	_, err := rm.sdkDelete(context.Background(), r)
	var requeue *ackrequeue.RequeueNeededAfter
	if !errors.As(err, &requeue) {
		t.Fatalf("error is %T, want *ackrequeue.RequeueNeededAfter: %v", err, err)
	}
	if strings.Contains(err.Error(), "waiting to delete") {
		t.Errorf("error %q is from the deletable guard", err.Error())
	}
	if got := strings.Join(fake.calls, ","); got != "DeleteSnapshot" {
		t.Errorf("calls = %q, want DeleteSnapshot", got)
	}
}

func TestSetTagsFromAWSSkips(t *testing.T) {
	// No case may call ListTagsForResource (rm has no client).
	rm := &resourceManager{}
	key, value := "k", "v"
	desired := &svcapitypes.Snapshot{Spec: svcapitypes.SnapshotSpec{
		Tags: []*svcapitypes.Tag{{Key: &key, Value: &value}},
	}}
	arn := ackv1alpha1.AWSResourceName("arn:aws:fsx:us-west-2:111122223333:snapshot/fsvol-1/fsvolsnap-1")
	withARN := func(ko *svcapitypes.Snapshot) *svcapitypes.Snapshot {
		ko.Status.ACKResourceMetadata = &ackv1alpha1.ResourceMetadata{ARN: &arn}
		return ko
	}
	deleting := string(svcsdktypes.SnapshotLifecycleDeleting)

	// Being deleted, or DELETING: tags are replaced with a copy of desired's.
	for name, ko := range map[string]*svcapitypes.Snapshot{
		"being deleted": withARN(&svcapitypes.Snapshot{
			ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &metav1.Time{}},
		}),
		"DELETING": withARN(&svcapitypes.Snapshot{Status: svcapitypes.SnapshotStatus{
			Lifecycle: &deleting,
		}}),
	} {
		if err := rm.setTagsFromAWS(context.Background(), desired, ko); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(ko.Spec.Tags) != 1 || *ko.Spec.Tags[0].Key != key || *ko.Spec.Tags[0].Value != value {
			t.Fatalf("%s: tags = %v, want desired's", name, ko.Spec.Tags)
		}
		if ko.Spec.Tags[0] == desired.Spec.Tags[0] {
			t.Fatalf("%s: tags alias desired's", name)
		}
	}

	// No ARN yet: tags are left as they are.
	ko := &svcapitypes.Snapshot{}
	other := "other"
	ko.Spec.Tags = []*svcapitypes.Tag{{Key: &other}}
	if err := rm.setTagsFromAWS(context.Background(), desired, ko); err != nil {
		t.Fatalf("no ARN: %v", err)
	}
	if len(ko.Spec.Tags) != 1 || *ko.Spec.Tags[0].Key != other {
		t.Fatalf("no ARN: tags changed to %v", ko.Spec.Tags)
	}
}

func TestKeepDesiredTags(t *testing.T) {
	k := "k"
	ko := &svcapitypes.Snapshot{Spec: svcapitypes.SnapshotSpec{
		Tags: []*svcapitypes.Tag{{Key: &k}},
	}}
	keepDesiredTags(&svcapitypes.Snapshot{}, ko)
	if ko.Spec.Tags != nil {
		t.Fatalf("nil desired tags: tags = %v, want nil", ko.Spec.Tags)
	}
	keepDesiredTags(nil, nil)
	keepDesiredTags(nil, &svcapitypes.Snapshot{})
}
