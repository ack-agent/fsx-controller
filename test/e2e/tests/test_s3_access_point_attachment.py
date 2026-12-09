# Copyright Amazon.com Inc. or its affiliates. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License"). You may
# not use this file except in compliance with the License. A copy of the
# License is located at
#
# 	 http://aws.amazon.com/apache2.0/
#
# or in the "license" file accompanying this file. This file is distributed
# on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
# express or implied. See the License for the specific language governing
# permissions and limitations under the License.

"""Integration tests for the FSx S3AccessPointAttachment resource.

Topology: an ONTAP FileSystem CR, an SVM CR (fileSystemRef), a Volume CR
(storageVirtualMachineRef) and an S3AccessPointAttachment CR (volumeRef). The
ONTAP chain is used because an OpenZFS attachment needs an HA file system,
and the shared OpenZFS fixture is SINGLE_AZ_1.

The resource has no update API: every spec field is create-only, and any
delta would make the CR Terminal (NotImplemented). The test therefore checks
that the CR settles with no delta after AVAILABLE, that the write-only access
point policy stays in the spec, and that immutable edits are rejected either
by the API server (CEL, Kubernetes 1.25+) or by the controller (Terminal, no
AWS call), depending on what the test cluster supports.

As in the other FSx tests, the lifecycle is one test so pytest-xdist cannot
reorder the steps or build a second file system.
"""

import json
import logging
import time

import boto3
import pytest
from kubernetes.client.rest import ApiException

from acktest.aws.identity import get_account_id
from acktest.k8s import condition
from acktest.k8s import resource as k8s
from acktest.resources import random_suffix_name

from e2e import CRD_GROUP, CRD_VERSION, load_fsx_resource, service_marker
from e2e.replacement_values import REPLACEMENT_VALUES
from e2e.tests.helper import (
    INITIAL_TAG_VALUE,
    SECOND_TAG_KEY,
    SECOND_TAG_VALUE,
    TAG_KEY,
    FSxValidator,
    S3AccessPointAttachmentValidator,
    StorageVirtualMachineValidator,
    VolumeValidator,
    delete_cr,
    wait_for_synced_or_terminal,
)

FS_RESOURCE_PLURAL = "filesystems"
SVM_RESOURCE_PLURAL = "storagevirtualmachines"
VOLUME_RESOURCE_PLURAL = "volumes"
ATTACHMENT_RESOURCE_PLURAL = "s3accesspointattachments"

GIB = 1024 ** 3
ONTAP_VOLUME_SIZE = 20 * GIB

# ONTAP up to ~30 min to AVAILABLE; ~10 min to disappear.
FS_CREATE_WAIT_PERIODS = 80
FS_CREATE_PERIOD_LENGTH = 30
FS_DELETE_WAIT_PERIODS = 40
FS_DELETE_PERIOD_LENGTH = 30

CREATE_WAIT_AFTER_SECONDS = 30
SVM_CREATE_WAIT_PERIODS = 80
SVM_CREATE_PERIOD_LENGTH = 15
SVM_DELETE_WAIT_PERIODS = 60
SVM_DELETE_PERIOD_LENGTH = 15
VOLUME_CREATE_WAIT_PERIODS = 60
VOLUME_CREATE_PERIOD_LENGTH = 15
VOLUME_DELETE_WAIT_PERIODS = 40
VOLUME_DELETE_PERIOD_LENGTH = 15

ATTACHMENT_CREATE_WAIT_PERIODS = 40
ATTACHMENT_CREATE_PERIOD_LENGTH = 15
ATTACHMENT_DELETE_WAIT_PERIODS = 40
ATTACHMENT_DELETE_PERIOD_LENGTH = 15
# Time to let further reconciles run after Synced before checking that the
# CR is still settled (no NotImplemented Terminal from a delta).
SETTLE_SECONDS = 60
MODIFY_WAIT_AFTER_SECONDS = 15
# An immutable edit and its revert take one reconcile each.
IMMUTABLE_WAIT_PERIODS = 20
IMMUTABLE_PERIOD_LENGTH = 15


def _ref(plural, name):
    return k8s.CustomResourceReference(
        CRD_GROUP, CRD_VERSION, plural, name, namespace="default",
    )


@pytest.fixture(scope="module")
def ontap_file_system(fsx_client):
    resource_name = random_suffix_name("ack-fsx-s3ap-ontap-fs", 32)
    replacements = REPLACEMENT_VALUES.copy()
    replacements["FILE_SYSTEM_NAME"] = resource_name
    resource_data = load_fsx_resource(
        "ontap_file_system", additional_replacements=replacements,
    )
    ref = _ref(FS_RESOURCE_PLURAL, resource_name)
    k8s.create_custom_resource(ref, resource_data)

    file_system_id = None
    try:
        k8s.wait_resource_consumed_by_controller(ref)
        wait_for_synced_or_terminal(
            ref,
            wait_periods=FS_CREATE_WAIT_PERIODS,
            period_length=FS_CREATE_PERIOD_LENGTH,
        )
        file_system_id = k8s.get_resource(ref)["status"]["id"]
        yield (resource_name, file_system_id)
    finally:
        if file_system_id is None and k8s.get_resource_exists(ref):
            file_system_id = (k8s.get_resource(ref) or {}).get("status", {}).get("id")
        delete_cr(ref, FS_DELETE_WAIT_PERIODS, FS_DELETE_PERIOD_LENGTH)
        if file_system_id is not None:
            assert FSxValidator(fsx_client).wait_until_gone(file_system_id)


@pytest.fixture(scope="module")
def ontap_svm(fsx_client, ontap_file_system):
    """Teardown runs after the volume's: FSx rejects deleting an SVM that
    still has non-root volumes."""
    (file_system_name, _) = ontap_file_system
    cr_name = random_suffix_name("ack-fsx-s3ap-svm", 32)
    replacements = REPLACEMENT_VALUES.copy()
    replacements.update({
        "SVM_CR_NAME": cr_name,
        "SVM_NAME": random_suffix_name("ackfsxs3apsvm", 20).replace("-", "_"),
        "FILE_SYSTEM_NAME": file_system_name,
        # UNIX so the attachment's UNIX root identity can access the volume.
        "ROOT_VOLUME_SECURITY_STYLE": "UNIX",
        "TAG_KEY": TAG_KEY,
        "TAG_VALUE": INITIAL_TAG_VALUE,
        "SECOND_TAG_KEY": SECOND_TAG_KEY,
        "SECOND_TAG_VALUE": SECOND_TAG_VALUE,
    })
    resource_data = load_fsx_resource(
        "storage_virtual_machine", additional_replacements=replacements,
    )
    ref = _ref(SVM_RESOURCE_PLURAL, cr_name)
    k8s.create_custom_resource(ref, resource_data)
    svm_id = None
    try:
        k8s.wait_resource_consumed_by_controller(ref)
        wait_for_synced_or_terminal(ref, SVM_CREATE_WAIT_PERIODS, SVM_CREATE_PERIOD_LENGTH)
        svm_id = k8s.get_resource(ref)["status"]["id"]
        yield cr_name
    finally:
        if svm_id is None and k8s.get_resource_exists(ref):
            svm_id = (k8s.get_resource(ref) or {}).get("status", {}).get("id")
        delete_cr(ref, SVM_DELETE_WAIT_PERIODS, SVM_DELETE_PERIOD_LENGTH)
        if svm_id is not None:
            assert StorageVirtualMachineValidator(fsx_client).wait_until_gone(svm_id)


@pytest.fixture(scope="module")
def ontap_volume(fsx_client, ontap_svm):
    """Teardown runs after the attachment's: the volume must not have an
    attached access point when it is deleted. volume_ontap.yaml sets
    skip-final-backup, so no backup outlives the test."""
    svm_cr_name = ontap_svm
    cr_name = random_suffix_name("ack-fsx-s3ap-vol", 32)
    replacements = REPLACEMENT_VALUES.copy()
    replacements.update({
        "VOLUME_CR_NAME": cr_name,
        # ONTAP volume names are [A-Za-z0-9_]; no hyphens.
        "VOLUME_NAME": random_suffix_name("ackfsxs3apvol", 20).replace("-", "_"),
        "SVM_CR_NAME": svm_cr_name,
        "SIZE_IN_BYTES": str(ONTAP_VOLUME_SIZE),
        "TAG_KEY": TAG_KEY,
        "TAG_VALUE": INITIAL_TAG_VALUE,
        "SECOND_TAG_KEY": SECOND_TAG_KEY,
        "SECOND_TAG_VALUE": SECOND_TAG_VALUE,
    })
    resource_data = load_fsx_resource("volume_ontap", additional_replacements=replacements)
    ref = _ref(VOLUME_RESOURCE_PLURAL, cr_name)
    k8s.create_custom_resource(ref, resource_data)
    volume_id = None
    try:
        time.sleep(CREATE_WAIT_AFTER_SECONDS)
        assert k8s.wait_resource_consumed_by_controller(ref) is not None
        wait_for_synced_or_terminal(
            ref, VOLUME_CREATE_WAIT_PERIODS, VOLUME_CREATE_PERIOD_LENGTH,
        )
        volume_id = k8s.get_resource(ref)["status"]["id"]
        yield (cr_name, volume_id)
    finally:
        if volume_id is None and k8s.get_resource_exists(ref):
            volume_id = (k8s.get_resource(ref) or {}).get("status", {}).get("id")
        delete_cr(ref, VOLUME_DELETE_WAIT_PERIODS, VOLUME_DELETE_PERIOD_LENGTH)
        if volume_id is not None:
            assert VolumeValidator(fsx_client).wait_until_gone(volume_id)


@pytest.fixture(scope="module")
def attachment(fsx_client, ontap_volume):
    (volume_cr_name, volume_id) = ontap_volume
    cr_name = random_suffix_name("ack-fsx-s3ap", 32)
    # Attachment (and S3 access point) names are [a-z0-9-], 3-50 chars.
    attachment_name = random_suffix_name("ack-fsx-s3ap", 32)
    replacements = REPLACEMENT_VALUES.copy()
    replacements.update({
        "ATTACHMENT_CR_NAME": cr_name,
        "ATTACHMENT_NAME": attachment_name,
        "VOLUME_CR_NAME": volume_cr_name,
    })
    resource_data = load_fsx_resource(
        "s3_access_point_attachment", additional_replacements=replacements,
    )
    logging.debug(resource_data)
    ref = _ref(ATTACHMENT_RESOURCE_PLURAL, cr_name)
    k8s.create_custom_resource(ref, resource_data)
    try:
        time.sleep(CREATE_WAIT_AFTER_SECONDS)
        assert k8s.wait_resource_consumed_by_controller(ref) is not None
        wait_for_synced_or_terminal(
            ref, ATTACHMENT_CREATE_WAIT_PERIODS, ATTACHMENT_CREATE_PERIOD_LENGTH,
        )
        yield (ref, volume_id, attachment_name, resource_data)
    finally:
        # Keyed by name, so this is safe even if the create never reached AWS.
        delete_cr(ref, ATTACHMENT_DELETE_WAIT_PERIODS, ATTACHMENT_DELETE_PERIOD_LENGTH)
        assert S3AccessPointAttachmentValidator(fsx_client).wait_until_gone(
            attachment_name,
        )


def _assert_settled(ref):
    cr = k8s.get_resource(ref)
    by_type = {c["type"]: c for c in cr["status"].get("conditions") or []}
    for t in (condition.CONDITION_TYPE_TERMINAL, condition.CONDITION_TYPE_RECOVERABLE):
        c = by_type.get(t)
        assert c is None or c.get("status") != "True", c
    condition.assert_synced(ref)


def _wait_synced_at_current_generation(ref):
    """Waits for Synced=True observed at the CR's current generation,
    ignoring a Terminal condition left over from an earlier generation."""
    for _ in range(IMMUTABLE_WAIT_PERIODS):
        cr = k8s.get_resource(ref) or {}
        generation = cr.get("metadata", {}).get("generation")
        for c in cr.get("status", {}).get("conditions") or []:
            if (
                c["type"] == condition.CONDITION_TYPE_RESOURCE_SYNCED
                and c.get("status") == "True"
                and c.get("observedGeneration") == generation
            ):
                return
        time.sleep(IMMUTABLE_PERIOD_LENGTH)
    raise AssertionError(
        f"{ref.name} did not recover Synced after revert: "
        f"{(k8s.get_resource(ref) or {}).get('status', {}).get('conditions')}"
    )


@service_marker
class TestS3AccessPointAttachment:
    def test_crud(self, fsx_client, attachment):
        (ref, volume_id, attachment_name, resource_data) = attachment
        validator = S3AccessPointAttachmentValidator(fsx_client)
        self._assert_created(ref, validator, volume_id, attachment_name, resource_data)
        self._assert_no_delta_after_available(ref)
        self._assert_immutable(ref, validator, attachment_name, resource_data)
        self._delete_and_assert(ref, validator, attachment_name)

    def _assert_created(self, ref, validator, volume_id, attachment_name, resource_data):
        cr = k8s.get_resource(ref)
        status = cr["status"]
        assert status["lifecycle"] == "AVAILABLE"
        ap = status.get("s3AccessPoint") or {}
        assert ap.get("alias"), status
        assert ap.get("resourceARN"), status
        assert ap.get("vpcConfiguration", {}).get("vpcID") == REPLACEMENT_VALUES["VPC_ID"]

        spec = cr["spec"]
        # volumeRef is kept and the resolved ID is not persisted.
        assert spec["ontapConfiguration"]["volumeRef"]["from"]["name"]
        # The write-only policy must survive Create and every read.
        desired_policy = resource_data["spec"]["s3AccessPointConfiguration"]["policy"]
        assert spec["s3AccessPointConfiguration"]["policy"] == desired_policy
        assert (
            spec["s3AccessPointConfiguration"]["vpcConfiguration"]["vpcID"]
            == REPLACEMENT_VALUES["VPC_ID"]
        )

        # AWS side.
        observed = validator.get(attachment_name)
        logging.info(f"DescribeS3AccessPointAttachments: {observed}")
        assert observed is not None
        assert observed["Lifecycle"] == "AVAILABLE"
        assert observed["Type"] == "ONTAP"
        ontap = observed["OntapConfiguration"]
        assert ontap["VolumeId"] == volume_id
        assert ontap["FileSystemIdentity"]["Type"] == "UNIX"
        assert ontap["FileSystemIdentity"]["UnixUser"]["Name"] == "root"
        assert observed["S3AccessPoint"]["Alias"] == ap["alias"]
        assert observed["S3AccessPoint"]["ResourceARN"] == ap["resourceARN"]

        # Describe never returns the policy; read it from S3 Control.
        assert json.loads(self._get_policy(attachment_name)) == json.loads(desired_policy)

    def _assert_no_delta_after_available(self, ref):
        """Any delta goes Terminal (no update API), e.g. if Describe
        normalizes a create-only member. Let further reconciles run, then
        require the CR to still be Synced with no Terminal condition."""
        time.sleep(SETTLE_SECONDS)
        _assert_settled(ref)

    def _assert_immutable(self, ref, validator, attachment_name, resource_data):
        """Create-only members cannot be changed.

        The CRD's x-kubernetes-validations (self == oldSelf) rules are
        enforced only by API servers with CEL CRD validation (Kubernetes
        1.25+; the e2e KIND cluster may be older and drop them). Each edit is
        therefore checked on whichever path applies:

        * CEL enforced: the API server rejects the patch with 422.
        * CEL not enforced: the controller sees the delta, and since the
          resource has no update API, goes Terminal ("not implemented")
          without calling AWS; reverting the edit brings Synced back.

        S3AccessPointConfiguration is write-only (Describe never returns it,
        so latest copies desired): without CEL an edit yields no delta and is
        silently ignored. That gap is documented in generator.yaml; the test
        pins the behaviour and checks the policy in AWS is untouched.
        """
        desired_policy = resource_data["spec"]["s3AccessPointConfiguration"]["policy"]
        delta_edits = (
            ({"spec": {"type": "OPENZFS"}},
             {"spec": {"type": "ONTAP"}}),
            ({"spec": {"ontapConfiguration": {"fileSystemIdentity": {
                "unixUser": {"name": "nobody"}}}}},
             {"spec": {"ontapConfiguration": {"fileSystemIdentity": {
                "unixUser": {"name": "root"}}}}}),
        )
        for edit, revert in delta_edits:
            if self._rejected_by_api_server(ref, edit):
                continue
            assert k8s.wait_on_condition(
                ref, condition.CONDITION_TYPE_TERMINAL, "True",
                wait_periods=IMMUTABLE_WAIT_PERIODS,
                period_length=IMMUTABLE_PERIOD_LENGTH,
            ), f"{edit} did not make the CR Terminal"
            cr = k8s.get_resource(ref)
            by_type = {c["type"]: c for c in cr["status"].get("conditions") or []}
            terminal = by_type[condition.CONDITION_TYPE_TERMINAL]
            assert "not implemented" in (terminal.get("message") or ""), terminal
            self._assert_aws_unchanged(validator, attachment_name)

            k8s.patch_custom_resource(ref, revert)
            time.sleep(MODIFY_WAIT_AFTER_SECONDS)
            # Not wait_for_synced_or_terminal: the Terminal condition from
            # the edit stays until the revert is reconciled.
            _wait_synced_at_current_generation(ref)
            _assert_settled(ref)

        policy_edit = {"spec": {"s3AccessPointConfiguration": {"policy": "{}"}}}
        if not self._rejected_by_api_server(ref, policy_edit):
            time.sleep(MODIFY_WAIT_AFTER_SECONDS)
            wait_for_synced_or_terminal(
                ref, IMMUTABLE_WAIT_PERIODS, IMMUTABLE_PERIOD_LENGTH,
                current_generation=True,
            )
            _assert_settled(ref)
            self._assert_aws_unchanged(validator, attachment_name)
            assert json.loads(self._get_policy(attachment_name)) == json.loads(desired_policy)
            k8s.patch_custom_resource(
                ref, {"spec": {"s3AccessPointConfiguration": {"policy": desired_policy}}},
            )
            wait_for_synced_or_terminal(
                ref, IMMUTABLE_WAIT_PERIODS, IMMUTABLE_PERIOD_LENGTH,
                current_generation=True,
            )
        _assert_settled(ref)

    @staticmethod
    def _rejected_by_api_server(ref, patch) -> bool:
        """True if the CEL immutability rule rejected the patch; False if the
        API server accepted it (no CEL support)."""
        try:
            k8s.patch_custom_resource(ref, patch)
        except ApiException as e:
            assert e.status == 422, e
            assert "immutable" in str(e.body), e.body
            return True
        logging.info(f"API server accepted {patch}: CEL validation not enforced")
        return False

    @staticmethod
    def _get_policy(attachment_name):
        return boto3.client("s3control").get_access_point_policy(
            AccountId=str(get_account_id()), Name=attachment_name,
        )["Policy"]

    @staticmethod
    def _assert_aws_unchanged(validator, attachment_name):
        observed = validator.get(attachment_name)
        assert observed is not None
        assert observed["Lifecycle"] == "AVAILABLE"
        assert observed["Type"] == "ONTAP"
        identity = observed["OntapConfiguration"]["FileSystemIdentity"]
        assert identity["Type"] == "UNIX"
        assert identity["UnixUser"]["Name"] == "root"

    def _delete_and_assert(self, ref, validator, attachment_name):
        """Delete is async: the finalizer is held until Describe reports
        S3AccessPointAttachmentNotFound, so once the CR is gone the
        attachment must already be gone in AWS."""
        delete_cr(ref, ATTACHMENT_DELETE_WAIT_PERIODS, ATTACHMENT_DELETE_PERIOD_LENGTH)
        assert validator.get(attachment_name) is None
