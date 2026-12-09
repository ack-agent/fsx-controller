	// FAILED is final (the attachment must be deleted and recreated); surface
	// it as Terminal with FSx's LifecycleTransitionReason rather than
	// requeueing forever.
	if err := terminalIfFailed(ko); err != nil {
		return &resource{ko}, err
	}
