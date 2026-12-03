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
	"fmt"
	"time"

	ackrequeue "github.com/aws-controllers-k8s/runtime/pkg/requeue"
	ackrtlog "github.com/aws-controllers-k8s/runtime/pkg/runtime/log"
	"github.com/aws/aws-sdk-go-v2/aws"
	svcsdk "github.com/aws/aws-sdk-go-v2/service/fsx"
	svcsdktypes "github.com/aws/aws-sdk-go-v2/service/fsx/types"

	svcapitypes "github.com/aws-controllers-k8s/fsx-controller/apis/v1alpha1"
	"github.com/aws-controllers-k8s/fsx-controller/pkg/util"
)

// requeueWaitWhileDeleting is returned from the delete path while FSx still
// reports the snapshot: DeleteSnapshot is asynchronous.
var requeueWaitWhileDeleting = ackrequeue.NeededAfter(
	fmt.Errorf(
		"snapshot is in %q state, requeuing until it is fully deleted",
		svcsdktypes.SnapshotLifecycleDeleting,
	),
	15*time.Second,
)

// syncTags brings the snapshot's AWS tags in line with Spec.Tags using
// TagResource/UntagResource (see util.SyncTags).
func (rm *resourceManager) syncTags(
	ctx context.Context,
	desired *resource,
	latest *resource,
) (err error) {
	rlog := ackrtlog.FromContext(ctx)
	exit := rlog.Trace("rm.syncTags")
	defer func() { exit(err) }()

	return util.SyncTags(
		ctx, desired.ko.Spec.Tags, latest.ko.Spec.Tags,
		latest.ko.Status.ACKResourceMetadata, convertToOrderedACKTags,
		rm.sdkapi, rm.metrics,
	)
}

// setTagsFromAWS sets ko.Spec.Tags from ListTagsForResource (see
// util.GetTags). The sibling Volume and SVM Describe calls report no tags even
// though the model includes them, so tags are read from the tagging API, which
// is correct either way. It keeps desired's tags during deletion, so a
// tag-read failure cannot block delete, and does nothing until the ARN is
// known.
func (rm *resourceManager) setTagsFromAWS(
	ctx context.Context,
	desired *svcapitypes.Snapshot,
	ko *svcapitypes.Snapshot,
) (err error) {
	if ko.DeletionTimestamp != nil ||
		(ko.Status.Lifecycle != nil &&
			*ko.Status.Lifecycle == string(svcsdktypes.SnapshotLifecycleDeleting)) {
		keepDesiredTags(desired, ko)
		return nil
	}
	if ko.Status.ACKResourceMetadata == nil || ko.Status.ACKResourceMetadata.ARN == nil {
		return nil
	}
	rlog := ackrtlog.FromContext(ctx)
	exit := rlog.Trace("rm.setTagsFromAWS")
	defer func() { exit(err) }()

	tags, err := util.GetTags(ctx, rm.sdkapi, rm.metrics, string(*ko.Status.ACKResourceMetadata.ARN))
	if err != nil {
		return err
	}
	ko.Spec.Tags = tags
	return nil
}

// keepDesiredTags sets ko.Spec.Tags to a deep copy of desired's tags, so tags
// read during deletion are not patched onto the CR.
func keepDesiredTags(desired, ko *svcapitypes.Snapshot) {
	if desired == nil || ko == nil {
		return
	}
	ko.Spec.Tags = util.CopyTags(desired.Spec.Tags)
}

// setDeletingLifecycle records the lifecycle returned by DeleteSnapshot
// (falling back to DELETING) on r, so Status shows the delete in progress.
// Later reconciles are held by the deletable.when guard, which does not patch
// Status, so this value stays.
func setDeletingLifecycle(
	r *resource,
	resp *svcsdk.DeleteSnapshotOutput,
) {
	if resp != nil && resp.Lifecycle != "" {
		r.ko.Status.Lifecycle = aws.String(string(resp.Lifecycle))
		return
	}
	r.ko.Status.Lifecycle = aws.String(string(svcsdktypes.SnapshotLifecycleDeleting))
}
