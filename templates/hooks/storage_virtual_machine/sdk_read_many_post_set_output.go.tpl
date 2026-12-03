	// Describe never returns the AD join Password; keep desired's secret
	// reference so the CR does not lose it.
	restoreADPassword(r.ko, ko)
	// Create-only and not always reported by Describe; keep the declared
	// value when Describe returns none.
	restoreRootVolumeSecurityStyle(r.ko, ko)
	// FAILED is final; surface it as Terminal with FSx's
	// LifecycleTransitionReason rather than requeueing forever. Checked
	// before the tag read so a failing ListTagsForResource cannot hide it.
	if err := terminalIfFailed(ko); err != nil {
		keepDesiredTags(r.ko, ko)
		return &resource{ko}, err
	}
	// Describe does not report SVM tags; read them from ListTagsForResource
	// (skipped during deletion, keeping desired's).
	if err := rm.setTagsFromAWS(ctx, r.ko, ko); err != nil {
		return nil, err
	}
