	// Read tags from ListTagsForResource (skipped during deletion, keeping
	// desired's). DescribeVolumes and DescribeStorageVirtualMachines do not
	// report tags; whether DescribeSnapshots does is checked by
	// test_snapshot.py.
	if err := rm.setTagsFromAWS(ctx, r.ko, ko); err != nil {
		return nil, err
	}
