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

"""Integration tests for the FSx Snapshot resource.

Topology: an OpenZFS FileSystem CR, a Volume CR whose parent is the file
system's root volume (read through boto3; it is not a CR), a Snapshot CR
of that volume resolved through volumeRef, and a second Snapshot CR of the
root volume set through volumeID.

The log records how many UpdateSnapshot calls a rename costs before the
resource settles (Name ignores the Update response; if Describe lags, the
delta would resend UpdateSnapshot).

As in the other FSx tests, the lifecycle is one test so pytest-xdist cannot
reorder the steps or build a second file system.
"""

import logging
import time

import pytest

from acktest import tags
from acktest.k8s import condition
from acktest.k8s import resource as k8s
from acktest.resources import random_suffix_name

from e2e import CRD_GROUP, CRD_VERSION, load_fsx_resource, service_marker
from e2e.replacement_values import REPLACEMENT_VALUES
from e2e.tests.helper import (
    INITIAL_TAG_VALUE,
    INITIAL_TAGS,
    SECOND_TAG_KEY,
    SECOND_TAG_VALUE,
    TAG_KEY,
    UPDATED_TAGS,
    FSxValidator,
    SnapshotValidator,
    VolumeValidator,
    delete_cr,
    get_controller_api_call_count,
    wait_for_synced_or_terminal,
)

FS_RESOURCE_PLURAL = "filesystems"
VOLUME_RESOURCE_PLURAL = "volumes"
SNAPSHOT_RESOURCE_PLURAL = "snapshots"

# OpenZFS ~20 min to AVAILABLE; ~10 min to disappear.
FS_CREATE_WAIT_PERIODS = 80
FS_CREATE_PERIOD_LENGTH = 30
FS_DELETE_WAIT_PERIODS = 40
FS_DELETE_PERIOD_LENGTH = 30

CREATE_WAIT_AFTER_SECONDS = 30
VOLUME_CREATE_WAIT_PERIODS = 60
VOLUME_CREATE_PERIOD_LENGTH = 15
VOLUME_DELETE_WAIT_PERIODS = 40
VOLUME_DELETE_PERIOD_LENGTH = 15

SNAPSHOT_CREATE_WAIT_PERIODS = 40
SNAPSHOT_CREATE_PERIOD_LENGTH = 15
MODIFY_WAIT_AFTER_SECONDS = 15
SNAPSHOT_MODIFY_WAIT_PERIODS = 40
SNAPSHOT_MODIFY_PERIOD_LENGTH = 15
SNAPSHOT_DELETE_WAIT_PERIODS = 40
SNAPSHOT_DELETE_PERIOD_LENGTH = 15

RENAME_SUFFIX = "-renamed"


def _ref(plural, name):
    return k8s.CustomResourceReference(
        CRD_GROUP, CRD_VERSION, plural, name, namespace="default",
    )


@pytest.fixture(scope="module")
def openzfs_file_system(fsx_client):
    resource_name = random_suffix_name("ack-fsx-snap-ozfs-fs", 32)
    replacements = REPLACEMENT_VALUES.copy()
    replacements["FILE_SYSTEM_NAME"] = resource_name
    resource_data = load_fsx_resource(
        "openzfs_file_system", additional_replacements=replacements,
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
        fs = FSxValidator(fsx_client).get_file_system(file_system_id)
        yield (file_system_id, fs["OpenZFSConfiguration"]["RootVolumeId"])
    finally:
        if file_system_id is None and k8s.get_resource_exists(ref):
            file_system_id = (k8s.get_resource(ref) or {}).get("status", {}).get("id")
        delete_cr(ref, FS_DELETE_WAIT_PERIODS, FS_DELETE_PERIOD_LENGTH)
        if file_system_id is not None:
            assert FSxValidator(fsx_client).wait_until_gone(file_system_id)


@pytest.fixture(scope="module")
def openzfs_volume(fsx_client, openzfs_file_system):
    """Teardown runs after the snapshot's: FSx rejects deleting a volume that
    still has snapshots unless delete options are set."""
    (_, root_volume_id) = openzfs_file_system
    cr_name = random_suffix_name("ack-fsx-snap-vol", 32)
    replacements = REPLACEMENT_VALUES.copy()
    replacements.update({
        "VOLUME_CR_NAME": cr_name,
        "VOLUME_NAME": random_suffix_name("ackfsxsnapvol", 20).replace("-", "_"),
        "PARENT_VOLUME_ID": root_volume_id,
        "TAG_KEY": TAG_KEY,
        "TAG_VALUE": INITIAL_TAG_VALUE,
    })
    resource_data = load_fsx_resource("volume_openzfs", additional_replacements=replacements)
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
def snapshot(fsx_client, openzfs_volume):
    (volume_cr_name, volume_id) = openzfs_volume
    cr_name = random_suffix_name("ack-fsx-snap", 32)
    snapshot_name = random_suffix_name("ack-fsx-snap", 32)
    replacements = REPLACEMENT_VALUES.copy()
    replacements.update({
        "SNAPSHOT_CR_NAME": cr_name,
        "SNAPSHOT_NAME": snapshot_name,
        "VOLUME_CR_NAME": volume_cr_name,
        "TAG_KEY": TAG_KEY,
        "TAG_VALUE": INITIAL_TAG_VALUE,
        "SECOND_TAG_KEY": SECOND_TAG_KEY,
        "SECOND_TAG_VALUE": SECOND_TAG_VALUE,
    })
    resource_data = load_fsx_resource("snapshot", additional_replacements=replacements)
    logging.debug(resource_data)
    ref = _ref(SNAPSHOT_RESOURCE_PLURAL, cr_name)
    k8s.create_custom_resource(ref, resource_data)
    snapshot_id = None
    try:
        time.sleep(CREATE_WAIT_AFTER_SECONDS)
        assert k8s.wait_resource_consumed_by_controller(ref) is not None
        wait_for_synced_or_terminal(
            ref, SNAPSHOT_CREATE_WAIT_PERIODS, SNAPSHOT_CREATE_PERIOD_LENGTH,
        )
        snapshot_id = k8s.get_resource(ref)["status"]["id"]
        yield (ref, volume_cr_name, volume_id, snapshot_id, snapshot_name)
    finally:
        if snapshot_id is None and k8s.get_resource_exists(ref):
            snapshot_id = (k8s.get_resource(ref) or {}).get("status", {}).get("id")
        delete_cr(ref, SNAPSHOT_DELETE_WAIT_PERIODS, SNAPSHOT_DELETE_PERIOD_LENGTH)
        if snapshot_id is not None:
            assert SnapshotValidator(fsx_client).wait_until_gone(snapshot_id)


def _assert_tags(validator, snapshot_id, cr, expected):
    """Tags must match in AWS (ListTagsForResource) and in the CR spec."""
    listed = validator.list_tags(snapshot_id)
    tags.assert_ack_system_tags(tags=listed)
    tags.assert_equal_without_ack_tags(expected=expected, actual=listed)
    tags.assert_equal(
        expected=expected, actual=cr["spec"].get("tags"),
        key_member_name="key", value_member_name="value",
    )


def _assert_settled(ref):
    cr = k8s.get_resource(ref)
    by_type = {c["type"]: c for c in cr["status"].get("conditions") or []}
    for t in (condition.CONDITION_TYPE_TERMINAL, condition.CONDITION_TYPE_RECOVERABLE):
        c = by_type.get(t)
        assert c is None or c.get("status") != "True", c
    condition.assert_synced(ref)


def _patch_tags_and_assert_no_update(ref, validator, snapshot_id, new_tags):
    """Tags-only change: tags land through TagResource/UntagResource and no
    UpdateSnapshot is sent, which also proves the rest of the spec converges
    with Describe."""
    before = get_controller_api_call_count("UpdateSnapshot")
    k8s.patch_custom_resource(ref, {
        "spec": {"tags": [{"key": k, "value": v} for k, v in new_tags.items()]},
    })
    time.sleep(MODIFY_WAIT_AFTER_SECONDS)
    # Synced may still be True from the pre-update reconcile; poll AWS.
    assert validator.wait_until(
        snapshot_id,
        lambda _: tags.clean(validator.list_tags(snapshot_id)) == new_tags,
        "re-tagged",
        wait_periods=SNAPSHOT_MODIFY_WAIT_PERIODS,
        period_length=SNAPSHOT_MODIFY_PERIOD_LENGTH,
    )
    wait_for_synced_or_terminal(
        ref, SNAPSHOT_MODIFY_WAIT_PERIODS, SNAPSHOT_MODIFY_PERIOD_LENGTH,
        current_generation=True,
    )
    _assert_tags(validator, snapshot_id, k8s.get_resource(ref), new_tags)
    after = get_controller_api_call_count("UpdateSnapshot")
    assert after == before, (
        f"UpdateSnapshot count went from {before} to {after}: "
        + (
            "the controller restarted mid-window (counter reset)"
            if after < before
            else "a non-Tags delta caused an UpdateSnapshot call"
        )
    )
    _assert_settled(ref)


@service_marker
class TestSnapshot:
    def test_crud(self, fsx_client, openzfs_file_system, snapshot):
        (_, root_volume_id) = openzfs_file_system
        (ref, volume_cr_name, volume_id, snapshot_id, snapshot_name) = snapshot
        validator = SnapshotValidator(fsx_client)
        self._assert_created(ref, validator, volume_cr_name, volume_id, snapshot_id, snapshot_name)
        self._volume_id_snapshot_and_assert(validator, root_volume_id)
        _patch_tags_and_assert_no_update(ref, validator, snapshot_id, UPDATED_TAGS)
        new_name = snapshot_name + RENAME_SUFFIX
        self._rename_and_assert(ref, validator, snapshot_id, new_name)
        # Describe must converge with the renamed spec: no idle UpdateSnapshot.
        _patch_tags_and_assert_no_update(ref, validator, snapshot_id, INITIAL_TAGS)
        self._adopt_and_assert(validator, volume_id, snapshot_id, new_name)
        self._delete_and_assert(ref, validator, snapshot_id)

    def _assert_created(self, ref, validator, volume_cr_name, volume_id, snapshot_id, snapshot_name):
        assert snapshot_id is not None
        condition.assert_synced(ref)
        cr = k8s.get_resource(ref)
        assert cr["status"]["lifecycle"] == "AVAILABLE"
        assert cr["status"]["ackResourceMetadata"]["arn"] is not None
        assert cr["spec"]["volumeRef"]["from"]["name"] == volume_cr_name
        assert cr["spec"]["name"] == snapshot_name

        snap = validator.get(snapshot_id)
        assert snap is not None
        logging.info(f"Describe for a new snapshot: {snap}")
        assert snap["Lifecycle"] == "AVAILABLE"
        assert snap["Name"] == snapshot_name
        assert snap["VolumeId"] == volume_id
        assert snap["ResourceARN"] == cr["status"]["ackResourceMetadata"]["arn"]
        # The read hook calls ListTagsForResource because DescribeSnapshots
        # has not reported tags; logged for information only.
        logging.info(f"DescribeSnapshots tags: {validator.get_described_tags(snapshot_id)}")
        _assert_tags(validator, snapshot_id, cr, INITIAL_TAGS)

    def _volume_id_snapshot_and_assert(self, validator, root_volume_id):
        """Snapshots the root volume through volumeID (it is not a CR, so
        volumeRef cannot be used). CreateSnapshot's response omits VolumeId;
        the CR must keep volumeID and reach Synced, including after a
        rename."""
        cr_name = random_suffix_name("ack-fsx-snap-root", 32)
        snapshot_name = random_suffix_name("ack-fsx-snap-root", 32)
        replacements = REPLACEMENT_VALUES.copy()
        replacements.update({
            "SNAPSHOT_CR_NAME": cr_name,
            "SNAPSHOT_NAME": snapshot_name,
            "VOLUME_ID": root_volume_id,
        })
        resource_data = load_fsx_resource(
            "snapshot_volume_id", additional_replacements=replacements,
        )
        ref = _ref(SNAPSHOT_RESOURCE_PLURAL, cr_name)
        k8s.create_custom_resource(ref, resource_data)
        snapshot_id = None
        try:
            time.sleep(CREATE_WAIT_AFTER_SECONDS)
            assert k8s.wait_resource_consumed_by_controller(ref) is not None
            # Record the ID before waiting for Synced so cleanup can wait for
            # the snapshot even if the CR never syncs.
            snapshot_id = (k8s.get_resource(ref) or {}).get("status", {}).get("id")
            wait_for_synced_or_terminal(
                ref, SNAPSHOT_CREATE_WAIT_PERIODS, SNAPSHOT_CREATE_PERIOD_LENGTH,
            )
            cr = k8s.get_resource(ref)
            snapshot_id = cr["status"]["id"]
            assert cr["spec"]["volumeID"] == root_volume_id
            snap = validator.get(snapshot_id)
            assert snap is not None
            assert snap["VolumeId"] == root_volume_id
            _assert_settled(ref)

            new_name = snapshot_name + RENAME_SUFFIX
            k8s.patch_custom_resource(ref, {"spec": {"name": new_name}})
            time.sleep(MODIFY_WAIT_AFTER_SECONDS)
            assert validator.wait_until(
                snapshot_id,
                lambda s: s["Name"] == new_name,
                "renamed",
                wait_periods=SNAPSHOT_MODIFY_WAIT_PERIODS,
                period_length=SNAPSHOT_MODIFY_PERIOD_LENGTH,
            )
            wait_for_synced_or_terminal(
                ref, SNAPSHOT_MODIFY_WAIT_PERIODS, SNAPSHOT_MODIFY_PERIOD_LENGTH,
                current_generation=True,
            )
            cr = k8s.get_resource(ref)
            assert cr["spec"]["volumeID"] == root_volume_id
            assert cr["spec"]["name"] == new_name
            _assert_settled(ref)
        finally:
            if snapshot_id is None and k8s.get_resource_exists(ref):
                snapshot_id = (k8s.get_resource(ref) or {}).get("status", {}).get("id")
            delete_cr(ref, SNAPSHOT_DELETE_WAIT_PERIODS, SNAPSHOT_DELETE_PERIOD_LENGTH)
            # Gone before the file system fixture tears down.
            if snapshot_id is not None:
                assert validator.wait_until_gone(snapshot_id)

    def _rename_and_assert(self, ref, validator, snapshot_id, new_name):
        """Changes spec.name. UpdateSnapshot runs as an async SNAPSHOT_UPDATE
        action, so poll Describe, then check the spec kept the new name and
        record how many UpdateSnapshot calls the rename took."""
        before = get_controller_api_call_count("UpdateSnapshot")
        k8s.patch_custom_resource(ref, {"spec": {"name": new_name}})
        time.sleep(MODIFY_WAIT_AFTER_SECONDS)
        assert validator.wait_until(
            snapshot_id,
            lambda s: s["Name"] == new_name,
            "renamed",
            wait_periods=SNAPSHOT_MODIFY_WAIT_PERIODS,
            period_length=SNAPSHOT_MODIFY_PERIOD_LENGTH,
        )
        wait_for_synced_or_terminal(
            ref, SNAPSHOT_MODIFY_WAIT_PERIODS, SNAPSHOT_MODIFY_PERIOD_LENGTH,
            current_generation=True,
        )
        after = get_controller_api_call_count("UpdateSnapshot")
        logging.info(f"rename took {after - before} UpdateSnapshot call(s)")
        assert after > before, "the rename sent no UpdateSnapshot"
        assert k8s.get_resource(ref)["spec"]["name"] == new_name
        _assert_settled(ref)

    def _adopt_and_assert(self, validator, volume_id, snapshot_id, name):
        """Adopts the snapshot by ID into a minimal CR; deletion-policy
        retain leaves the snapshot for the original CR."""
        adopted_name = random_suffix_name("ack-fsx-snap-adopt", 32)
        replacements = REPLACEMENT_VALUES.copy()
        replacements["ADOPTED_SNAPSHOT_CR_NAME"] = adopted_name
        replacements["SNAPSHOT_ID"] = snapshot_id
        resource_data = load_fsx_resource(
            "snapshot_adoption", additional_replacements=replacements,
        )
        adopted_ref = _ref(SNAPSHOT_RESOURCE_PLURAL, adopted_name)
        k8s.create_custom_resource(adopted_ref, resource_data)
        try:
            k8s.wait_resource_consumed_by_controller(adopted_ref)
            wait_for_synced_or_terminal(
                adopted_ref, SNAPSHOT_CREATE_WAIT_PERIODS, SNAPSHOT_CREATE_PERIOD_LENGTH,
            )
            cr = k8s.get_resource(adopted_ref)
            assert cr["status"]["id"] == snapshot_id
            assert cr["spec"]["volumeID"] == volume_id
            assert cr["spec"]["name"] == name
        finally:
            delete_cr(adopted_ref, SNAPSHOT_DELETE_WAIT_PERIODS, SNAPSHOT_DELETE_PERIOD_LENGTH)
        # deletion-policy: retain must leave the snapshot in place.
        assert validator.get(snapshot_id) is not None

    def _delete_and_assert(self, ref, validator, snapshot_id):
        delete_cr(ref, SNAPSHOT_DELETE_WAIT_PERIODS, SNAPSHOT_DELETE_PERIOD_LENGTH)
        # The finalizer is held until Describe reports SnapshotNotFound, so
        # the snapshot is gone (or nearly) once the CR is.
        assert validator.wait_until_gone(snapshot_id, wait_periods=4, period_length=15)
