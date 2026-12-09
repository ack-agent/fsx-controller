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
	"fmt"
	"time"

	ackerr "github.com/aws-controllers-k8s/runtime/pkg/errors"
	ackrequeue "github.com/aws-controllers-k8s/runtime/pkg/requeue"
	"github.com/aws/aws-sdk-go-v2/aws"
	svcsdk "github.com/aws/aws-sdk-go-v2/service/fsx"
	svcsdktypes "github.com/aws/aws-sdk-go-v2/service/fsx/types"

	svcapitypes "github.com/aws-controllers-k8s/fsx-controller/apis/v1alpha1"
)

// requeueWaitWhileDeleting is returned from the delete path while FSx still
// reports the attachment: DetachAndDeleteS3AccessPoint is asynchronous.
var requeueWaitWhileDeleting = ackrequeue.NeededAfter(
	fmt.Errorf(
		"S3 access point attachment is in %q state, requeuing until it is fully deleted",
		svcsdktypes.S3AccessPointAttachmentLifecycleDeleting,
	),
	15*time.Second,
)

// terminalIfFailed returns a Terminal error when the attachment is FAILED,
// which is final: it must be deleted and recreated. MISCONFIGURED stays
// retryable. Skipped during delete: the delete path's ReadOne aborts on any
// non-NotFound error.
func terminalIfFailed(ko *svcapitypes.S3AccessPointAttachment) error {
	if ko == nil || ko.Status.Lifecycle == nil {
		return nil
	}
	if ko.DeletionTimestamp != nil {
		return nil
	}
	if *ko.Status.Lifecycle != string(svcsdktypes.S3AccessPointAttachmentLifecycleFailed) {
		return nil
	}
	reason := "no lifecycle transition reason reported"
	if ko.Status.LifecycleTransitionReason != nil &&
		ko.Status.LifecycleTransitionReason.Message != nil {
		reason = *ko.Status.LifecycleTransitionReason.Message
	}
	return ackerr.NewTerminalError(fmt.Errorf(
		"S3 access point attachment is in FAILED state and cannot recover: %s", reason,
	))
}

// setDeletingLifecycle records the lifecycle returned by
// DetachAndDeleteS3AccessPoint (falling back to DELETING) on r, so Status
// shows the delete in progress. Later reconciles are held by the
// deletable.when guard, which does not patch Status, so this value stays.
func setDeletingLifecycle(
	r *resource,
	resp *svcsdk.DetachAndDeleteS3AccessPointOutput,
) {
	if resp != nil && resp.Lifecycle != "" {
		r.ko.Status.Lifecycle = aws.String(string(resp.Lifecycle))
		return
	}
	r.ko.Status.Lifecycle = aws.String(string(svcsdktypes.S3AccessPointAttachmentLifecycleDeleting))
}
