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

package s_3_access_point_attachment

import (
	"errors"
	"strings"
	"testing"

	ackerr "github.com/aws-controllers-k8s/runtime/pkg/errors"
	"github.com/aws/aws-sdk-go-v2/aws"
	svcsdk "github.com/aws/aws-sdk-go-v2/service/fsx"
	svcsdktypes "github.com/aws/aws-sdk-go-v2/service/fsx/types"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	svcapitypes "github.com/aws-controllers-k8s/fsx-controller/apis/v1alpha1"
)

func TestTerminalIfFailed(t *testing.T) {
	withLifecycle := func(l string) *svcapitypes.S3AccessPointAttachment {
		ko := &svcapitypes.S3AccessPointAttachment{}
		ko.Status.Lifecycle = aws.String(l)
		return ko
	}
	for _, l := range []string{"AVAILABLE", "CREATING", "UPDATING", "MISCONFIGURED", "DELETING"} {
		if err := terminalIfFailed(withLifecycle(l)); err != nil {
			t.Fatalf("%s: got %v, want nil", l, err)
		}
	}
	if err := terminalIfFailed(nil); err != nil {
		t.Fatalf("nil ko: got %v", err)
	}
	if err := terminalIfFailed(&svcapitypes.S3AccessPointAttachment{}); err != nil {
		t.Fatalf("nil lifecycle: got %v", err)
	}

	ko := withLifecycle("FAILED")
	err := terminalIfFailed(ko)
	var term *ackerr.TerminalError
	if !errors.As(err, &term) {
		t.Fatalf("FAILED without reason: got %v, want terminal", err)
	}
	ko.Status.LifecycleTransitionReason = &svcapitypes.LifecycleTransitionReason{
		Message: aws.String("volume not reachable"),
	}
	err = terminalIfFailed(ko)
	if !errors.As(err, &term) || !strings.Contains(err.Error(), "volume not reachable") {
		t.Fatalf("FAILED: got %v, want terminal with reason", err)
	}

	ko.DeletionTimestamp = &metav1.Time{}
	if err := terminalIfFailed(ko); err != nil {
		t.Fatalf("FAILED while deleting: got %v, want nil", err)
	}
}

func TestSetDeletingLifecycle(t *testing.T) {
	cases := []struct {
		name string
		resp *svcsdk.DetachAndDeleteS3AccessPointOutput
		want string
	}{
		{
			name: "lifecycle from response",
			resp: &svcsdk.DetachAndDeleteS3AccessPointOutput{
				Lifecycle: svcsdktypes.S3AccessPointAttachmentLifecycleFailed,
			},
			want: "FAILED",
		},
		{name: "nil response falls back to DELETING", resp: nil, want: "DELETING"},
		{
			name: "empty lifecycle falls back to DELETING",
			resp: &svcsdk.DetachAndDeleteS3AccessPointOutput{},
			want: "DELETING",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := &resource{ko: &svcapitypes.S3AccessPointAttachment{}}
			r.ko.Status.Lifecycle = aws.String("AVAILABLE")
			setDeletingLifecycle(r, tc.resp)
			if r.ko.Status.Lifecycle == nil || *r.ko.Status.Lifecycle != tc.want {
				t.Fatalf("Lifecycle = %v, want %s", aws.ToString(r.ko.Status.Lifecycle), tc.want)
			}
		})
	}
}
