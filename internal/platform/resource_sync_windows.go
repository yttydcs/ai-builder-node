package platform

// Windows replacement uses the same durable temp-file/rename contract as the
// existing Node state store. Directory fsync is not exposed by os.File.Sync.
func syncDirectory(_ string) error { return nil }
