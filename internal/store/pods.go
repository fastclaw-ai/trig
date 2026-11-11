package store

import "context"

// Pods heartbeat so the console can show the cluster.

// Heartbeat records that pod is alive.
func (s *Store) Heartbeat(ctx context.Context, pod string) error {
	_, err := s.exec(ctx, `INSERT INTO pods (id, heartbeat_at) VALUES (?, ?)
		ON CONFLICT (id) DO UPDATE SET heartbeat_at = excluded.heartbeat_at`, pod, Now())
	return err
}

// RemovePod drops a pod's heartbeat (clean shutdown).
func (s *Store) RemovePod(ctx context.Context, pod string) error {
	_, err := s.exec(ctx, `DELETE FROM pods WHERE id = ?`, pod)
	return err
}

// LivePods counts pods that heartbeat within staleMs.
func (s *Store) LivePods(ctx context.Context, staleMs int64) (int, error) {
	var n int
	err := s.queryRow(ctx, `SELECT COUNT(*) FROM pods WHERE heartbeat_at > ?`, Now()-staleMs).Scan(&n)
	return n, err
}
