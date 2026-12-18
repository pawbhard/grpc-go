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

package main

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	testpb "google.golang.org/grpc/interop/grpc_testing"
)

type fakeTestServer struct {
	testgrpc.UnimplementedTestServiceServer
	hostname string
	serverID string
}

func (f *fakeTestServer) UnaryCall(ctx context.Context, req *testpb.SimpleRequest) (*testpb.SimpleResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	grpc.SetHeader(ctx, metadata.Pairs("hostname", f.hostname, "x-init", "init-val"))
	grpc.SetTrailer(ctx, metadata.Pairs("x-trail", "trail-val"))

	if vals := md.Get("deny"); len(vals) > 0 && vals[0] == "true" {
		return nil, status.Error(codes.PermissionDenied, "blocked by policy")
	}

	resp := &testpb.SimpleResponse{
		Hostname: f.hostname,
		ServerId: f.serverID,
	}
	if req.GetResponseSize() > 0 {
		resp.Payload = &testpb.Payload{Body: make([]byte, req.GetResponseSize())}
	}
	return resp, nil
}

func (f *fakeTestServer) EmptyCall(ctx context.Context, _ *testpb.Empty) (*testpb.Empty, error) {
	grpc.SetHeader(ctx, metadata.Pairs("hostname", f.hostname))
	return &testpb.Empty{}, nil
}

func startFakeBackend(t *testing.T) testgrpc.TestServiceClient {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	srv := grpc.NewServer()
	testgrpc.RegisterTestServiceServer(srv, &fakeTestServer{
		hostname: "backend-pod-1",
		serverID: "go_test_server",
	})
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	conn.Connect()
	t.Cleanup(func() { conn.Close() })
	return testgrpc.NewTestServiceClient(conn)
}

func TestSendRpc(t *testing.T) {
	client := startFakeBackend(t)
	svc := &configureService{clients: []testgrpc.TestServiceClient{client}}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	t.Run("UnaryCall_OK_WithMetadata", func(t *testing.T) {
		resp, err := svc.SendRpc(ctx, &testpb.SendRpcRequest{
			RpcType:              testpb.ClientConfigureRequest_UNARY_CALL,
			TimeoutMs:            2000,
			RequestPayloadSize:   16,
			ResponsePayloadSize:  32,
			ResponseMetadataKeys: []string{"X-Init", "x-trail"},
		})
		if err != nil {
			t.Fatalf("SendRpc returned unexpected error: %v", err)
		}
		if got, want := codes.Code(resp.GetStatusCode()), codes.OK; got != want {
			t.Errorf("StatusCode = %v, want %v", got, want)
		}
		if got, want := resp.GetPeer(), "backend-pod-1"; got != want {
			t.Errorf("Peer = %q, want %q", got, want)
		}
		if got, want := resp.GetServerId(), "go_test_server"; got != want {
			t.Errorf("ServerId = %q, want %q", got, want)
		}
		if got, want := resp.GetResponsePayloadSize(), int32(32); got != want {
			t.Errorf("ResponsePayloadSize = %d, want %d", got, want)
		}
		if len(resp.GetResponseMetadata()) != 2 {
			t.Errorf("ResponseMetadata len = %d, want 2 (%v)", len(resp.GetResponseMetadata()), resp.GetResponseMetadata())
		}
	})

	t.Run("EmptyCall_OK", func(t *testing.T) {
		resp, err := svc.SendRpc(ctx, &testpb.SendRpcRequest{
			RpcType: testpb.ClientConfigureRequest_EMPTY_CALL,
		})
		if err != nil {
			t.Fatalf("SendRpc returned unexpected error: %v", err)
		}
		if got, want := codes.Code(resp.GetStatusCode()), codes.OK; got != want {
			t.Errorf("StatusCode = %v, want %v", got, want)
		}
		if got, want := resp.GetPeer(), "backend-pod-1"; got != want {
			t.Errorf("Peer = %q, want %q", got, want)
		}
	})

	t.Run("DownstreamPermissionDenied", func(t *testing.T) {
		resp, err := svc.SendRpc(ctx, &testpb.SendRpcRequest{
			RpcType: testpb.ClientConfigureRequest_UNARY_CALL,
			RequestMetadata: []*testpb.SendRpcRequest_MetadataEntry{
				{Key: "deny", Value: "true"},
			},
			ResponseMetadataKeys: []string{"*"},
		})
		if err != nil {
			t.Fatalf("SendRpc should return nil error for downstream RPC failure, got: %v", err)
		}
		if got, want := codes.Code(resp.GetStatusCode()), codes.PermissionDenied; got != want {
			t.Errorf("StatusCode = %v, want %v", got, want)
		}
		if got, want := resp.GetStatusMessage(), "blocked by policy"; got != want {
			t.Errorf("StatusMessage = %q, want %q", got, want)
		}
	})

	t.Run("InvalidChannelIndex", func(t *testing.T) {
		_, err := svc.SendRpc(ctx, &testpb.SendRpcRequest{
			RpcType:      testpb.ClientConfigureRequest_UNARY_CALL,
			ChannelIndex: 5,
		})
		if got, want := status.Code(err), codes.InvalidArgument; got != want {
			t.Errorf("status.Code(err) = %v, want %v", got, want)
		}
	})
}
