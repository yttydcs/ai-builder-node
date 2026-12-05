package platform

import "errors"

func (r *Runtime) retireUnknownConfiguration(id string, s *ownedSession, cause error) error {
	r.mu.Lock()
	s.closed = true
	delete(r.sessions, id)
	r.mu.Unlock()
	if s.cancel != nil {
		s.cancel()
	}
	closeErr := s.adapter.Close()
	stateErr := r.store.SetActive(id, false)
	if stateErr != nil {
		r.fail(stateErr)
	}
	emitErr := r.emit(id, "error", cause.Error(), nil)
	statusErr := r.emit(id, "status", "", map[string]any{"status": "error"})
	return errors.Join(cause, closeErr, stateErr, emitErr, statusErr)
}
