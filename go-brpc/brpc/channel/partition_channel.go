// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package channel

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/apache/brpc/go-brpc/brpc/controller"
	"github.com/apache/brpc/go-brpc/brpc/errno"
	"github.com/apache/brpc/go-brpc/brpc/naming"
	"github.com/apache/brpc/go-brpc/brpc/options"
)

// Partition represents a partition kind
type Partition struct {
	// Index of the partition kind, counting from 0
	Index int
	// Number of partition kinds
	NumPartitionKinds int
}

// PartitionParser parses partition from a string tag
type PartitionParser interface {
	// ParseFromTag parses partition from tag
	ParseFromTag(tag string) (*Partition, error)
}

// DefaultPartitionParser parses partition in format "index/total"
type DefaultPartitionParser struct{}

// ParseFromTag implements PartitionParser
func (p *DefaultPartitionParser) ParseFromTag(tag string) (*Partition, error) {
	parts := strings.Split(tag, "/")
	if len(parts) != 2 {
		return nil, fmt.Errorf("invalid partition tag format: %s", tag)
	}

	index, err := strconv.Atoi(parts[0])
	if err != nil {
		return nil, fmt.Errorf("invalid partition index: %s", parts[0])
	}

	total, err := strconv.Atoi(parts[1])
	if err != nil {
		return nil, fmt.Errorf("invalid partition total: %s", parts[1])
	}

	return &Partition{
		Index:             index,
		NumPartitionKinds: total,
	}, nil
}

// PartitionChannelOptions defines options for PartitionChannel
type PartitionChannelOptions struct {
	options.ChannelOptions

	// FailLimit is the max number of failed sub RPC before the whole RPC fails
	FailLimit int

	// CallMapper maps calls to sub channels
	CallMapper CallMapper

	// ResponseMerger merges responses from sub channels
	ResponseMerger ResponseMerger
}

// DefaultPartitionChannelOptions returns default options
func DefaultPartitionChannelOptions() *PartitionChannelOptions {
	return &PartitionChannelOptions{
		ChannelOptions: *options.DefaultChannelOptions(),
		FailLimit:      -1,
	}
}

// PartitionChannel is a specialized ParallelChannel for partitioned servers
type PartitionChannel struct {
	mu                 sync.RWMutex
	numPartitionKinds  int
	parser             PartitionParser
	options            PartitionChannelOptions
	namingServiceURL   string
	loadBalancerName   string
	partitionChannels  []*Channel // One channel per partition
	initialized        bool
}

// NewPartitionChannel creates a new PartitionChannel
func NewPartitionChannel() *PartitionChannel {
	return &PartitionChannel{}
}

// Init initializes the PartitionChannel
func (pc *PartitionChannel) Init(
	numPartitionKinds int,
	parser PartitionParser,
	namingServiceURL string,
	loadBalancerName string,
	opts *PartitionChannelOptions,
) error {
	pc.mu.Lock()
	defer pc.mu.Unlock()

	if numPartitionKinds <= 0 {
		return errno.New(errno.EINVAL, "numPartitionKinds must be positive")
	}

	if parser == nil {
		return errno.New(errno.EINVAL, "partition parser is required")
	}

	pc.numPartitionKinds = numPartitionKinds
	pc.parser = parser
	pc.namingServiceURL = namingServiceURL
	pc.loadBalancerName = loadBalancerName

	if opts != nil {
		pc.options = *opts
	} else {
		pc.options = *DefaultPartitionChannelOptions()
	}

	// Initialize partition channels
	pc.partitionChannels = make([]*Channel, numPartitionKinds)
	for i := 0; i < numPartitionKinds; i++ {
		ch := NewChannel()
		// Each partition channel will be initialized when servers are discovered
		pc.partitionChannels[i] = ch
	}

	// Start watching for servers
	go pc.watchServers()

	pc.initialized = true
	return nil
}

// watchServers watches for server changes from the naming service
func (pc *PartitionChannel) watchServers() {
	ns, err := naming.Create(pc.namingServiceURL)
	if err != nil {
		return
	}

	servers, err := ns.GetServers(pc.namingServiceURL)
	if err != nil {
		return
	}

	pc.updatePartitions(servers)

	// Watch for changes
	watchCh := ns.Watch(pc.namingServiceURL)
	if watchCh != nil {
		for servers := range watchCh {
			pc.updatePartitions(servers)
		}
	}
}

// updatePartitions updates the partition channels based on server list
func (pc *PartitionChannel) updatePartitions(servers []naming.ServerNode) {
	pc.mu.Lock()
	defer pc.mu.Unlock()

	// Group servers by partition
	partitionServers := make(map[int][]naming.ServerNode)
	for _, server := range servers {
		partition, err := pc.parser.ParseFromTag(server.Tag)
		if err != nil {
			continue
		}

		// Only accept servers with matching partition count
		if partition.NumPartitionKinds != pc.numPartitionKinds {
			continue
		}

		if partition.Index >= 0 && partition.Index < pc.numPartitionKinds {
			partitionServers[partition.Index] = append(partitionServers[partition.Index], server)
		}
	}

	// Update each partition channel
	for i := 0; i < pc.numPartitionKinds; i++ {
		if servers, ok := partitionServers[i]; ok && len(servers) > 0 {
			// Build server list string
			serverList := make([]string, len(servers))
			for j, s := range servers {
				serverList[j] = s.Address
			}

			// Initialize or update the partition channel
			opts := &pc.options.ChannelOptions
			pc.partitionChannels[i].InitWithNamingService(
				"list://"+strings.Join(serverList, ","),
				pc.loadBalancerName,
				opts,
			)
		}
	}
}

// CallMethod calls all partition channels in parallel
func (pc *PartitionChannel) CallMethod(ctx context.Context, cntl *controller.Controller, method string, request, response interface{}) error {
	pc.mu.RLock()
	if !pc.initialized {
		pc.mu.RUnlock()
		return errno.New(errno.EINVAL, "PartitionChannel not initialized")
	}

	channels := make([]*Channel, len(pc.partitionChannels))
	copy(channels, pc.partitionChannels)
	pc.mu.RUnlock()

	// Create a ParallelChannel to call all partitions
	pch := NewParallelChannel()
	pch.Init(&ParallelChannelOptions{
		TimeoutMs:    pc.options.TimeoutMs,
		FailLimit:    pc.options.FailLimit,
		SuccessLimit: -1,
	})

	for _, ch := range channels {
		if ch != nil {
			pch.AddChannel(ch, DoesNotOwnChannel, pc.options.CallMapper, pc.options.ResponseMerger)
		}
	}

	return pch.CallMethod(ctx, cntl, method, request, response)
}

// PartitionCount returns the number of partitions
func (pc *PartitionChannel) PartitionCount() int {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	return pc.numPartitionKinds
}

// CheckHealth checks the health of all partition channels
func (pc *PartitionChannel) CheckHealth() error {
	pc.mu.RLock()
	defer pc.mu.RUnlock()

	for _, ch := range pc.partitionChannels {
		if ch != nil {
			if err := ch.CheckHealth(); err != nil {
				return err
			}
		}
	}
	return nil
}

// DynamicPartitionChannel discovers differently partitioned servers automatically
type DynamicPartitionChannel struct {
	mu                sync.RWMutex
	parser            PartitionParser
	options           PartitionChannelOptions
	namingServiceURL  string
	loadBalancerName  string
	schan             *SelectiveChannel
	partitions        map[int]*PartitionChannel
	initialized       bool
}

// NewDynamicPartitionChannel creates a new DynamicPartitionChannel
func NewDynamicPartitionChannel() *DynamicPartitionChannel {
	return &DynamicPartitionChannel{
		partitions: make(map[int]*PartitionChannel),
	}
}

// Init initializes the DynamicPartitionChannel
func (dpc *DynamicPartitionChannel) Init(
	parser PartitionParser,
	namingServiceURL string,
	loadBalancerName string,
	opts *PartitionChannelOptions,
) error {
	dpc.mu.Lock()
	defer dpc.mu.Unlock()

	if parser == nil {
		return errno.New(errno.EINVAL, "partition parser is required")
	}

	dpc.parser = parser
	dpc.namingServiceURL = namingServiceURL
	dpc.loadBalancerName = loadBalancerName

	if opts != nil {
		dpc.options = *opts
	} else {
		dpc.options = *DefaultPartitionChannelOptions()
	}

	// Initialize selective channel for traffic distribution
	dpc.schan = NewSelectiveChannel()
	dpc.schan.Init(loadBalancerName, &dpc.options.ChannelOptions)

	// Start watching for servers
	go dpc.watchServers()

	dpc.initialized = true
	return nil
}

// watchServers watches for server changes and creates partition channels
func (dpc *DynamicPartitionChannel) watchServers() {
	ns, err := naming.Create(dpc.namingServiceURL)
	if err != nil {
		return
	}

	servers, err := ns.GetServers(dpc.namingServiceURL)
	if err != nil {
		return
	}

	dpc.updatePartitions(servers)

	// Watch for changes
	watchCh := ns.Watch(dpc.namingServiceURL)
	if watchCh != nil {
		for servers := range watchCh {
			dpc.updatePartitions(servers)
		}
	}
}

// updatePartitions discovers and creates partition channels dynamically
func (dpc *DynamicPartitionChannel) updatePartitions(servers []naming.ServerNode) {
	dpc.mu.Lock()
	defer dpc.mu.Unlock()

	// Discover partition kinds
	partitionKinds := make(map[int][]naming.ServerNode)
	for _, server := range servers {
		partition, err := dpc.parser.ParseFromTag(server.Tag)
		if err != nil {
			continue
		}

		key := partition.NumPartitionKinds
		partitionKinds[key] = append(partitionKinds[key], server)
	}

	// Create/update partition channels for each partition kind
	for numKinds, kindServers := range partitionKinds {
		if _, exists := dpc.partitions[numKinds]; !exists {
			// Create new partition channel
			pch := NewPartitionChannel()
			pch.Init(numKinds, dpc.parser, dpc.namingServiceURL, dpc.loadBalancerName, &dpc.options)
			dpc.partitions[numKinds] = pch

			// Add to selective channel
			dpc.schan.AddChannel(pch)
		}

		// Update servers for this partition kind
		dpc.partitions[numKinds].updatePartitions(kindServers)
	}
}

// CallMethod calls the appropriate partition channel based on load balancing
func (dpc *DynamicPartitionChannel) CallMethod(ctx context.Context, cntl *controller.Controller, method string, request, response interface{}) error {
	dpc.mu.RLock()
	if !dpc.initialized {
		dpc.mu.RUnlock()
		return errno.New(errno.EINVAL, "DynamicPartitionChannel not initialized")
	}
	schan := dpc.schan
	dpc.mu.RUnlock()

	return schan.CallMethod(ctx, cntl, method, request, response)
}

// CheckHealth checks the health of all partition channels
func (dpc *DynamicPartitionChannel) CheckHealth() error {
	dpc.mu.RLock()
	defer dpc.mu.RUnlock()

	for _, pch := range dpc.partitions {
		if err := pch.CheckHealth(); err != nil {
			return err
		}
	}
	return nil
}
