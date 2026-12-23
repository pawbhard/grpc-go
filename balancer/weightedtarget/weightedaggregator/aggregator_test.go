/*
 *
 * Copyright 2026 gRPC authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package weightedaggregator_test

import (
	"errors"
	"testing"

	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/balancer/base"
	"google.golang.org/grpc/balancer/weightedtarget/weightedaggregator"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/internal/grpctest"
	"google.golang.org/grpc/internal/testutils"
)

type s struct {
	grpctest.Tester
}

func Test(t *testing.T) {
	grpctest.RunSubTests(t, s{})
}

type readyPicker struct {
	id string
}

func (p readyPicker) Pick(balancer.PickInfo) (balancer.PickResult, error) {
	return balancer.PickResult{}, nil
}

// TestStickyTransientFailure verifies that once a child enters
// TransientFailure, subsequent Connecting (including repeated Connecting) and
// Idle updates neither exit TransientFailure nor overwrite the child's failing
// picker with a queuing picker, while fresh TransientFailure updates and Ready
// updates propagate as expected.
func (s) TestStickyTransientFailure(t *testing.T) {
	cc := testutils.NewBalancerClientConn(t)
	wbsa := weightedaggregator.New(cc, nil, testutils.NewTestWRR)
	wbsa.Start()

	wbsa.Add("c1", 1)
	wbsa.Add("c2", 1)
	<-cc.NewStateCh
	<-cc.NewPickerCh

	err1 := errors.New("c1 transient failure")
	err2 := errors.New("c2 transient failure")
	wbsa.UpdateState("c1", balancer.State{
		ConnectivityState: connectivity.TransientFailure,
		Picker:            base.NewErrPicker(err1),
	})
	<-cc.NewStateCh
	<-cc.NewPickerCh

	wbsa.UpdateState("c2", balancer.State{
		ConnectivityState: connectivity.TransientFailure,
		Picker:            base.NewErrPicker(err2),
	})
	if got := <-cc.NewStateCh; got != connectivity.TransientFailure {
		t.Fatalf("state after both children TF = %v, want %v", got, connectivity.TransientFailure)
	}
	<-cc.NewPickerCh

	// Non-READY transitions (single Connecting, repeated Connecting, Idle) from
	// a child in TransientFailure must be ignored and preserve the failing picker.
	for _, st := range []connectivity.State{
		connectivity.Connecting,
		connectivity.Connecting,
		connectivity.Idle,
	} {
		wbsa.UpdateState("c1", balancer.State{
			ConnectivityState: st,
			Picker:            base.NewErrPicker(balancer.ErrNoSubConnAvailable),
		})
		select {
		case got := <-cc.NewStateCh:
			t.Fatalf("unexpected state update %v on TF -> %v transition", got, st)
		default:
		}
		select {
		case <-cc.NewPickerCh:
			t.Fatalf("unexpected picker update on TF -> %v transition", st)
		default:
		}
	}

	// Trigger a rebuild via a fresh TransientFailure error on c2 and verify c1's
	// original failing picker was NOT overwritten with ErrNoSubConnAvailable.
	err2Updated := errors.New("c2 updated transient failure")
	wbsa.UpdateState("c2", balancer.State{
		ConnectivityState: connectivity.TransientFailure,
		Picker:            base.NewErrPicker(err2Updated),
	})
	if got := <-cc.NewStateCh; got != connectivity.TransientFailure {
		t.Fatalf("state after updated TF = %v, want %v", got, connectivity.TransientFailure)
	}
	p := <-cc.NewPickerCh
	seenErr1, seenErr2Updated := false, false
	for i := 0; i < 4; i++ {
		_, err := p.Pick(balancer.PickInfo{})
		if errors.Is(err, balancer.ErrNoSubConnAvailable) {
			t.Fatalf("Pick() returned ErrNoSubConnAvailable in TransientFailure; failing picker was overwritten")
		}
		if errors.Is(err, err1) {
			seenErr1 = true
		}
		if errors.Is(err, err2Updated) {
			seenErr2Updated = true
		}
	}
	if !seenErr1 || !seenErr2Updated {
		t.Fatalf("Pick() errors missing expected TF errors: seenErr1=%v, seenErr2Updated=%v", seenErr1, seenErr2Updated)
	}

	// Transitioning c1 to Ready must exit sticky TransientFailure.
	wbsa.UpdateState("c1", balancer.State{
		ConnectivityState: connectivity.Ready,
		Picker:            readyPicker{id: "c1"},
	})
	if got := <-cc.NewStateCh; got != connectivity.Ready {
		t.Fatalf("state after c1 Ready = %v, want %v", got, connectivity.Ready)
	}
	p = <-cc.NewPickerCh
	if _, err := p.Pick(balancer.PickInfo{}); err != nil {
		t.Fatalf("Pick() in Ready returned unexpected error: %v", err)
	}
}
