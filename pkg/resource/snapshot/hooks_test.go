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
	"testing"

	ackv1alpha1 "github.com/aws-controllers-k8s/runtime/apis/core/v1alpha1"
	"github.com/aws/aws-sdk-go-v2/aws"
	svcsdk "github.com/aws/aws-sdk-go-v2/service/fsx"
	svcsdktypes "github.com/aws/aws-sdk-go-v2/service/fsx/types"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	svcapitypes "github.com/aws-controllers-k8s/fsx-controller/apis/v1alpha1"
)

func TestSetDeletingLifecycle(t *testing.T) {
	r := &resource{&svcapitypes.Snapshot{}}
	setDeletingLifecycle(r, nil)
	if got := aws.ToString(r.ko.Status.Lifecycle); got != "DELETING" {
		t.Fatalf("fallback lifecycle = %q, want DELETING", got)
	}
	r = &resource{&svcapitypes.Snapshot{}}
	setDeletingLifecycle(r, &svcsdk.DeleteSnapshotOutput{})
	if got := aws.ToString(r.ko.Status.Lifecycle); got != "DELETING" {
		t.Fatalf("empty response lifecycle = %q, want DELETING", got)
	}
	setDeletingLifecycle(r, &svcsdk.DeleteSnapshotOutput{
		Lifecycle: svcsdktypes.SnapshotLifecycleDeleting,
	})
	if got := aws.ToString(r.ko.Status.Lifecycle); got != "DELETING" {
		t.Fatalf("lifecycle = %q, want DELETING", got)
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
