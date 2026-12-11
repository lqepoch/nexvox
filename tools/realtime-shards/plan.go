// Package shards validates bounded, local split-process load plans.
// Package shards 校验受限的本地多进程负载计划。
package shards

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

const (
	maxWorkers        = 4
	maxPeers          = 1_000
	maxRooms          = 8
	maxEvents         = 64
	maxPublishes      = 256
	maxRate           = 100
	fdReserve         = 32
	aggregateFDBudget = 2_304
)

type profile struct {
	workers, peers, rooms, events, rate int
}

var smoke = profile{workers: 2, peers: 8, rooms: 1, events: 5}

type layout struct {
	profile
	totalPeers, expected int
	publishes            int
	serverFDs, workerFDs int
	aggregateFDs         int
}

func parseProfile(raw string) (profile, error) {
	if raw == "" {
		return smoke, nil
	}
	parts := strings.Split(raw, ",")
	if len(parts) != 5 {
		return profile{}, errors.New("expected workers,peers_per_worker,rooms_per_worker,events_per_room,publications_per_second")
	}
	var values [5]int
	for i, part := range parts {
		value, err := strconv.Atoi(part)
		if err != nil || value <= 0 || strconv.Itoa(value) != part {
			return profile{}, fmt.Errorf("invalid profile field %d: must be a positive decimal integer", i+1)
		}
		values[i] = value
	}
	return profile{values[0], values[1], values[2], values[3], values[4]}, nil
}

func makeLayout(spec profile, perProcess, aggregate uint64) (layout, error) {
	if spec.workers < 2 || spec.workers > maxWorkers || spec.peers < 1 || spec.peers > maxPeers/spec.workers ||
		spec.rooms < 1 || spec.rooms > min(maxRooms, spec.peers) || spec.events < 1 || spec.events > maxEvents ||
		spec.rate < 0 || spec.rate > maxRate || (spec.rate == 0 && spec != smoke) || perProcess == 0 || aggregate == 0 {
		return layout{}, errors.New("parameters exceed the bounded split-process proof")
	}
	total := spec.workers * spec.peers
	publishes := spec.events * spec.rooms * spec.workers
	if publishes > maxPublishes || (spec.rate > 0 && publishes > 10*spec.rate) {
		return layout{}, errors.New("profile exceeds the publication count or 10-second offered window")
	}
	p := layout{profile: spec, totalPeers: total, expected: total * spec.events, publishes: publishes}
	// One accepted socket per peer belongs to the coordinator; each worker owns only its clients.
	// 每个已接受连接在协调进程占一个套接字，工作进程只持有自己的客户端套接字。
	p.serverFDs = total + fdReserve + 3*spec.workers
	p.workerFDs = spec.peers + fdReserve
	p.aggregateFDs = p.serverFDs + spec.workers*p.workerFDs
	if uint64(max(p.serverFDs, p.workerFDs)) > perProcess {
		return p, fmt.Errorf("requires server=%d worker=%d FDs versus per-process budget=%d", p.serverFDs, p.workerFDs, perProcess)
	}
	if uint64(p.aggregateFDs) > aggregate {
		return p, fmt.Errorf("requires aggregate=%d FDs versus aggregate test budget=%d", p.aggregateFDs, aggregate)
	}
	return p, nil
}

func peersInRoom(peers, rooms, room int) int {
	return (peers + rooms - 1 - room) / rooms
}
