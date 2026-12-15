package tempo

import "time"

// autoReconnectLoop preserves the existing session and retries with bounded backoff.
// reconnect waits for readLoop() and writeLoop() to exit since they use the old TCP connection.
func (s *clientSession) autoReconnectLoop() {
	defer close(s.reconnectDone)
	for {
		select {
		case <-s.done:
			return
		case <-s.reconnectWake:
		}
		delay := 100 * time.Millisecond
		for {
			if err := s.reconnect(true); err == nil {
				break
			}
			timer := time.NewTimer(delay)
			select {
			case <-s.done:
				timer.Stop()
				return
			case <-timer.C:
			}

			// Exponential backoff with 2 second cap
			if delay < 2*time.Second {
				delay *= 2
				if delay > 2*time.Second {
					delay = 2 * time.Second
				}
			}
		}
	}
}
