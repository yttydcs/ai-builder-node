package platform

import "errors"

func (r *Runtime) cancelInspection(c Command) error {
	if err := payloadKeys(c.Payload, "inspectionId"); err != nil {
		return err
	}
	id := stringValue(c.Payload, "inspectionId")
	if !safeID.MatchString(id) || id == c.ID {
		return errors.New("inspectionId must identify the original inspection command")
	}
	if r.store != nil {
		r.store.mu.Lock()
		record, exists := r.store.data.Commands[id]
		finished := exists && record.Complete
		r.store.mu.Unlock()
		if finished {
			return nil
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if cancel := r.inspectionCancels[id]; cancel != nil {
		cancel()
		return nil
	}
	// Cancellation may be delivered just before its queued inspection starts.
	if r.canceledInspections == nil {
		r.canceledInspections = map[string]bool{}
	}
	if len(r.canceledInspections) >= 256 {
		return errors.New("too many pending inspection cancellations")
	}
	r.canceledInspections[id] = true
	return nil
}
