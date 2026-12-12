package config

import "slices"

type Timers struct {
	WatchNodes []string `json:"watch_nodes,omitempty"`
}

type TimersWriter struct{ st *Store }

func (w TimersWriter) WatchNodes(nodes []string) error {
	clean := slices.Clone(nodes)
	return w.st.Update(func(c *Config) { c.Timers.WatchNodes = clean })
}
