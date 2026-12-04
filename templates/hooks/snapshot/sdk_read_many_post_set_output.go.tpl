	// Read tags from ListTagsForResource (skipped during deletion, keeping
	// desired's). DescribeSnapshots does not report tags (Tags is always null,
	// verified live), nor do DescribeVolumes and
	// DescribeStorageVirtualMachines, so this hook is required.
	if err := rm.setTagsFromAWS(ctx, r.ko, ko); err != nil {
		return nil, err
	}
