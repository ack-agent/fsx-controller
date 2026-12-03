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

package storage_virtual_machine

import (
	"context"
	"fmt"
	"time"

	ackcompare "github.com/aws-controllers-k8s/runtime/pkg/compare"
	ackerr "github.com/aws-controllers-k8s/runtime/pkg/errors"
	ackrequeue "github.com/aws-controllers-k8s/runtime/pkg/requeue"
	ackrtlog "github.com/aws-controllers-k8s/runtime/pkg/runtime/log"
	"github.com/aws/aws-sdk-go-v2/aws"
	svcsdk "github.com/aws/aws-sdk-go-v2/service/fsx"
	svcsdktypes "github.com/aws/aws-sdk-go-v2/service/fsx/types"

	svcapitypes "github.com/aws-controllers-k8s/fsx-controller/apis/v1alpha1"
	"github.com/aws-controllers-k8s/fsx-controller/pkg/util"
)

// requeueWaitWhileDeleting is returned from the delete path while FSx still
// reports the SVM: DeleteStorageVirtualMachine is asynchronous.
var requeueWaitWhileDeleting = ackrequeue.NeededAfter(
	fmt.Errorf(
		"storage virtual machine is in %q state, requeuing until it is fully deleted",
		svcsdktypes.StorageVirtualMachineLifecycleDeleting,
	),
	15*time.Second,
)

// syncTags brings the SVM's AWS tags in line with Spec.Tags using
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
// util.GetTags): DescribeStorageVirtualMachines does not report SVM tags (e2e:
// Describe had no Tags even after TagResource succeeded). It keeps desired's
// tags during deletion, so a tag-read failure cannot block delete, and does
// nothing until the ARN is known.
func (rm *resourceManager) setTagsFromAWS(
	ctx context.Context,
	desired *svcapitypes.StorageVirtualMachine,
	ko *svcapitypes.StorageVirtualMachine,
) (err error) {
	if ko.DeletionTimestamp != nil ||
		(ko.Status.Lifecycle != nil &&
			*ko.Status.Lifecycle == string(svcsdktypes.StorageVirtualMachineLifecycleDeleting)) {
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

// keepDesiredTags sets ko.Spec.Tags to a deep copy of desired's tags, so a
// nil from Describe (which reports no tags) is not patched onto the CR.
func keepDesiredTags(desired, ko *svcapitypes.StorageVirtualMachine) {
	if desired == nil || ko == nil {
		return
	}
	ko.Spec.Tags = util.CopyTags(desired.Spec.Tags)
}

// restoreADPassword copies desired's ActiveDirectoryConfiguration
// .SelfManagedActiveDirectoryConfiguration.Password secret reference onto ko.
//
// Describe reports the AD block as SelfManagedActiveDirectoryAttributes, which
// has no Password, so the generated setter drops the reference. Only the
// write-only password is restored: the rest of the block is updatable and
// reported by Describe, so restoring the whole struct would mask drift. When
// either side has no self-managed AD block nothing is restored, so no
// configuration the user did not submit is fabricated.
func restoreADPassword(
	desired *svcapitypes.StorageVirtualMachine,
	ko *svcapitypes.StorageVirtualMachine,
) {
	if desired == nil || ko == nil {
		return
	}
	src := desired.Spec.ActiveDirectoryConfiguration
	dst := ko.Spec.ActiveDirectoryConfiguration
	if src == nil || dst == nil ||
		src.SelfManagedActiveDirectoryConfiguration == nil ||
		dst.SelfManagedActiveDirectoryConfiguration == nil {
		return
	}
	dst.SelfManagedActiveDirectoryConfiguration.Password =
		src.SelfManagedActiveDirectoryConfiguration.Password
}

// restoreRootVolumeSecurityStyle copies desired's RootVolumeSecurityStyle onto
// ko when DescribeStorageVirtualMachines reported none.
//
// The field is create-only (UpdateStorageVirtualMachineInput has no member for
// it), so restoring the declared value cannot mask a change the controller
// could apply. Without this, an omitted value would be read as nil and produce
// a delta, and so an Update, on every reconcile. When Describe does report a
// style, the observed value is kept.
func restoreRootVolumeSecurityStyle(
	desired *svcapitypes.StorageVirtualMachine,
	ko *svcapitypes.StorageVirtualMachine,
) {
	if desired == nil || ko == nil {
		return
	}
	if ko.Spec.RootVolumeSecurityStyle == nil {
		ko.Spec.RootVolumeSecurityStyle = desired.Spec.RootVolumeSecurityStyle
	}
}

// rejectUnexpressibleADChanges returns a terminal error when desired removes
// the Active Directory block (or its self-managed configuration) while FSx
// still reports one.
//
// This is a convergence check, not validation, mirroring FileSystem's
// rejectUnexpressibleChanges: UpdateSvmActiveDirectoryConfiguration has no
// member to unjoin an SVM from AD, and the generated newUpdateRequestPayload
// omits a nil block. The request would succeed without effect, Describe would
// keep reporting the block, and every reconcile would issue another Update.
// Editing the Spec to restore the block clears the terminal condition.
//
// The check keys on SelfManagedActiveDirectoryConfiguration being reported,
// not just the outer struct, so a partial block FSx might report for an SVM
// that never joined AD is not rejected. The no-AD case is covered by e2e:
// test_storage_virtual_machine.py asserts Describe reports no
// SelfManagedActiveDirectoryConfiguration for an SVM created without AD.
func rejectUnexpressibleADChanges(
	desired *resource,
	latest *resource,
	delta *ackcompare.Delta,
) error {
	if delta == nil || !delta.DifferentAt("Spec.ActiveDirectoryConfiguration") {
		return nil
	}
	if latest == nil || latest.ko == nil {
		return nil
	}
	latestAD := latest.ko.Spec.ActiveDirectoryConfiguration
	if latestAD == nil || latestAD.SelfManagedActiveDirectoryConfiguration == nil {
		return nil
	}
	desiredAD := desired.ko.Spec.ActiveDirectoryConfiguration
	if desiredAD != nil && desiredAD.SelfManagedActiveDirectoryConfiguration != nil {
		return nil
	}
	return ackerr.NewTerminalError(fmt.Errorf(
		"cannot remove Spec.ActiveDirectoryConfiguration.SelfManagedActiveDirectoryConfiguration: " +
			"UpdateStorageVirtualMachine cannot unjoin a storage virtual machine " +
			"from Active Directory, so the change would never be applied in FSx; " +
			"restore the Active Directory configuration in the Spec",
	))
}

// terminalIfFailed returns a terminal error when FSx reports the SVM as
// FAILED. The returned resource is non-nil so Status (and
// LifecycleTransitionReason) is still patched alongside the Terminal
// condition.
//
// MISCONFIGURED is deliberately excluded: FSx documents it as recoverable, and
// a Terminal condition would stop the requeue that observes recovery.
//
// Never while the CR is being deleted: the delete path calls ReadOne first and
// aborts on any error but NotFound, and FAILED SVMs are deletable.
func terminalIfFailed(ko *svcapitypes.StorageVirtualMachine) error {
	if ko == nil || ko.Status.Lifecycle == nil {
		return nil
	}
	if ko.DeletionTimestamp != nil {
		return nil
	}
	if *ko.Status.Lifecycle != string(svcsdktypes.StorageVirtualMachineLifecycleFailed) {
		return nil
	}
	reason := "no lifecycle transition reason reported"
	if ko.Status.LifecycleTransitionReason != nil &&
		ko.Status.LifecycleTransitionReason.Message != nil {
		reason = *ko.Status.LifecycleTransitionReason.Message
	}
	return ackerr.NewTerminalError(fmt.Errorf(
		"storage virtual machine is in FAILED state and cannot recover: %s", reason,
	))
}

// setDeletingLifecycle records the lifecycle returned by
// DeleteStorageVirtualMachine (falling back to DELETING) on r, so Status shows
// the delete in progress. Later reconciles are held by the deletable.when
// guard, which does not patch Status, so this value stays.
func setDeletingLifecycle(
	r *resource,
	resp *svcsdk.DeleteStorageVirtualMachineOutput,
) {
	if resp != nil && resp.Lifecycle != "" {
		r.ko.Status.Lifecycle = aws.String(string(resp.Lifecycle))
		return
	}
	r.ko.Status.Lifecycle = aws.String(string(svcsdktypes.StorageVirtualMachineLifecycleDeleting))
}
