	// Delete is async: the snapshot stays DELETING until FSx removes it, so
	// keep the finalizer. Later reconciles are held by the deletable.when
	// guard until Describe reports SnapshotNotFound; Status.Lifecycle comes
	// from ReadOne on those reconciles.
	if err == nil {
		return r, requeueWaitWhileDeleting
	}
