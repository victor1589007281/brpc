// Package naming provides naming service implementations.
// This file adds PeriodicNamingService base implementation.
package naming

import (
	"context"
	"sync"
	"time"
)

// DefaultNamingServiceAccessIntervalMs is the default interval for accessing naming service.
const DefaultNamingServiceAccessIntervalMs = 5000

// PeriodicNamingService is a base for naming services that periodically fetch server lists.
type PeriodicNamingService struct {
	mu       sync.RWMutex
	stopChan chan struct{}
	doneChan chan struct{}
	running  bool

	// GetServersFunc should be set by implementations to fetch servers.
	GetServersFunc func(serviceName string) ([]ServerNode, error)

	// GetIntervalMsFunc can be overridden to customize interval.
	GetIntervalMsFunc func() int

	// currentServers stores the last fetched server list.
	currentServers []ServerNode
}

// NewPeriodicNamingService creates a new PeriodicNamingService.
func NewPeriodicNamingService() *PeriodicNamingService {
	return &PeriodicNamingService{
		GetIntervalMsFunc: func() int {
			return DefaultNamingServiceAccessIntervalMs
		},
	}
}

// RunNamingService runs the naming service with periodic updates.
func (pns *PeriodicNamingService) RunNamingService(ctx context.Context, serviceName string, actions NamingServiceActions) error {
	pns.mu.Lock()
	if pns.running {
		pns.mu.Unlock()
		return ErrAlreadyRunning
	}
	pns.running = true
	pns.stopChan = make(chan struct{})
	pns.doneChan = make(chan struct{})
	pns.mu.Unlock()

	defer func() {
		pns.mu.Lock()
		pns.running = false
		close(pns.doneChan)
		pns.mu.Unlock()
	}()

	// Initial fetch
	if err := pns.fetchAndUpdate(serviceName, actions); err != nil {
		return err
	}

	intervalMs := pns.GetIntervalMsFunc()
	ticker := time.NewTicker(time.Duration(intervalMs) * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-pns.stopChan:
			return nil
		case <-ticker.C:
			// Update interval in case it changed
			newInterval := pns.GetIntervalMsFunc()
			if newInterval != intervalMs {
				intervalMs = newInterval
				ticker.Reset(time.Duration(intervalMs) * time.Millisecond)
			}

			if err := pns.fetchAndUpdate(serviceName, actions); err != nil {
				// Log error but continue
				continue
			}
		}
	}
}

func (pns *PeriodicNamingService) fetchAndUpdate(serviceName string, actions NamingServiceActions) error {
	if pns.GetServersFunc == nil {
		return ErrNoGetServersFunc
	}

	servers, err := pns.GetServersFunc(serviceName)
	if err != nil {
		return err
	}

	pns.mu.Lock()
	oldServers := pns.currentServers
	pns.currentServers = servers
	pns.mu.Unlock()

	// Calculate changes
	added, removed := diffServerLists(oldServers, servers)

	// Notify actions
	if actions != nil {
		if len(added) > 0 {
			actions.AddServers(added)
		}
		if len(removed) > 0 {
			actions.RemoveServers(removed)
		}
		actions.ResetServers(servers)
	}

	return nil
}

// Stop stops the periodic naming service.
func (pns *PeriodicNamingService) Stop() {
	pns.mu.Lock()
	if pns.running {
		close(pns.stopChan)
		pns.mu.Unlock()
		<-pns.doneChan
		return
	}
	pns.mu.Unlock()
}

// GetServers returns the current server list.
func (pns *PeriodicNamingService) GetServers() []ServerNode {
	pns.mu.RLock()
	defer pns.mu.RUnlock()

	result := make([]ServerNode, len(pns.currentServers))
	copy(result, pns.currentServers)
	return result
}

// NamingServiceActions defines actions to notify about server changes.
type NamingServiceActions interface {
	AddServers(servers []ServerNode)
	RemoveServers(servers []ServerNode)
	ResetServers(servers []ServerNode)
}

// SimpleNamingServiceActions is a simple implementation of NamingServiceActions.
type SimpleNamingServiceActions struct {
	OnAdd    func(servers []ServerNode)
	OnRemove func(servers []ServerNode)
	OnReset  func(servers []ServerNode)
}

// AddServers implements NamingServiceActions.
func (a *SimpleNamingServiceActions) AddServers(servers []ServerNode) {
	if a.OnAdd != nil {
		a.OnAdd(servers)
	}
}

// RemoveServers implements NamingServiceActions.
func (a *SimpleNamingServiceActions) RemoveServers(servers []ServerNode) {
	if a.OnRemove != nil {
		a.OnRemove(servers)
	}
}

// ResetServers implements NamingServiceActions.
func (a *SimpleNamingServiceActions) ResetServers(servers []ServerNode) {
	if a.OnReset != nil {
		a.OnReset(servers)
	}
}

// diffServerLists calculates the difference between two server lists.
func diffServerLists(old, new []ServerNode) (added, removed []ServerNode) {
	oldMap := make(map[string]ServerNode)
	newMap := make(map[string]ServerNode)

	for _, s := range old {
		key := serverNodeKey(s)
		oldMap[key] = s
	}

	for _, s := range new {
		key := serverNodeKey(s)
		newMap[key] = s
	}

	// Find added servers
	for key, s := range newMap {
		if _, exists := oldMap[key]; !exists {
			added = append(added, s)
		}
	}

	// Find removed servers
	for key, s := range oldMap {
		if _, exists := newMap[key]; !exists {
			removed = append(removed, s)
		}
	}

	return added, removed
}

func serverNodeKey(s ServerNode) string {
	return s.Host + ":" + s.Tag
}

// Error definitions
type PeriodicNamingError string

func (e PeriodicNamingError) Error() string { return string(e) }

const (
	ErrAlreadyRunning    PeriodicNamingError = "naming service is already running"
	ErrNoGetServersFunc  PeriodicNamingError = "no GetServersFunc defined"
)
