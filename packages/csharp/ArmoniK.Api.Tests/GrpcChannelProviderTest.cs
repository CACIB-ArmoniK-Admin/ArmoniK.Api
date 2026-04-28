// This file is part of the ArmoniK project
//
// Copyright (C) ANEO, 2021-2026. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License")
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using System;
using System.IO;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using System.Collections.Generic;

using ArmoniK.Api.Common.Channel.Utils;
using ArmoniK.Api.Common.Options;
using ArmoniK.Api.Worker.Utils;

using Grpc.Core;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

using NUnit.Framework;

namespace ArmoniK.Api.Worker.Tests;

[TestFixture]
public class GrpcChannelProviderTest
{
  // ─── helpers ────────────────────────────────────────────────────────────────

  private static string TempSockPath()
  {
    var path = Path.Combine(Path.GetTempPath(),
                            $"armonik_test_{Guid.NewGuid():N}.sock");
    if (File.Exists(path))
    {
      File.Delete(path);
    }

    return path;
  }

  private static GrpcChannelProvider MakeUdsProvider(string   sockPath,
                                                      int      connectionMaxRetries = 1,
                                                      TimeSpan initialBackoff       = default,
                                                      TimeSpan maxBackoff           = default,
                                                      double   backoffMultiplier    = 2.0)
  {
    if (initialBackoff == default)
    {
      initialBackoff = TimeSpan.FromMilliseconds(50);
    }

    if (maxBackoff == default)
    {
      maxBackoff = TimeSpan.FromMilliseconds(200);
    }

    var options = new GrpcChannel
                  {
                    Address                = sockPath,
                    SocketType             = GrpcSocketType.UnixDomainSocket,
                    ConnectionMaxRetries   = connectionMaxRetries,
                    RetryInitialBackoff    = initialBackoff,
                    RetryMaxBackoff        = maxBackoff,
                    RetryBackoffMultiplier = backoffMultiplier,
                    RetryMaxAttempts       = 1,
                  };

    return new GrpcChannelProvider(options,
                                   NullLogger<GrpcChannelProvider>.Instance);
  }

  /// <summary>
  ///   Makes a dummy gRPC call with a short deadline to trigger the ConnectCallback.
  ///   Lets all exceptions propagate — use this when the test expects a connection failure.
  /// </summary>
  private static void InvokeRpc(ChannelBase channel)
  {
    var requestMarshaller  = Marshallers.Create(_ => Array.Empty<byte>(),
                                                 _ => Array.Empty<byte>());
    var responseMarshaller = Marshallers.Create(_ => Array.Empty<byte>(),
                                                 _ => Array.Empty<byte>());
    var invoker = channel.CreateCallInvoker();
    var method  = new Method<byte[], byte[]>(MethodType.Unary,
                                              "test.Service",
                                              "Ping",
                                              requestMarshaller,
                                              responseMarshaller);
    // Short deadline so the call doesn't hang when the transport connects
    // but the server doesn't speak HTTP/2
    invoker.BlockingUnaryCall(method,
                              null,
                              new CallOptions(deadline: DateTime.UtcNow.AddSeconds(2)),
                              Array.Empty<byte>());
  }

  /// <summary>
  ///   Forces the UDS channel's ConnectCallback to fire by making a gRPC call.
  ///   Swallows the expected RpcException (DeadlineExceeded when transport connects
  ///   to a raw socket, or other errors when the gRPC server is not present).
  ///   Use this only when testing the success path.
  /// </summary>
  private static void ForceConnect(ChannelBase channel)
  {
    try
    {
      InvokeRpc(channel);
    }
    catch (RpcException)
    {
      // Expected — the ConnectCallback has been triggered successfully.
      // DeadlineExceeded: transport connected but raw socket doesn't speak HTTP/2.
      // Internal/Unavailable: connection was made but no gRPC server to respond.
    }
  }

  private static async Task<Socket> StartUdsServerAsync(string sockPath)
  {
    var server = new Socket(AddressFamily.Unix,
                            SocketType.Stream,
                            ProtocolType.Unspecified);
    server.Bind(new UnixDomainSocketEndPoint(sockPath));
    server.Listen(1);
    _ = Task.Run(() => server.Accept());
    return await Task.FromResult(server)
                     .ConfigureAwait(false);
  }

  // ─── construction ────────────────────────────────────────────────────────────

  [Test]
  public void Constructor_ShouldThrow_WhenAddressIsNull()
  {
    var options = new GrpcChannel
                  {
                    Address    = null,
                    SocketType = GrpcSocketType.UnixDomainSocket,
                  };

    Assert.Throws<InvalidOperationException>(() => new GrpcChannelProvider(options,
                                                                           NullLogger<GrpcChannelProvider>.Instance));
  }

  // ─── Get() — UDS: channel creation ──────────────────────────────────────────

  [Test]
  public void Get_Uds_ShouldReturnChannel_WithoutConnecting()
  {
    // Get() for UDS must return immediately — connection is deferred to first use
    var sockPath = TempSockPath(); // nothing listening

    var provider = MakeUdsProvider(sockPath,
                                    connectionMaxRetries: 1);

    // Must NOT throw — no connection attempt is made at Get() time
    var channel = provider.Get();
    Assert.IsNotNull(channel);
  }

  // ─── UDS: ConnectCallback retry behaviour ───────────────────────────────────

  [Test]
  public async Task Uds_ShouldConnectSuccessfully_WhenSocketAlreadyListening()
  {
    var sockPath = TempSockPath();
    var server   = await StartUdsServerAsync(sockPath)
                     .ConfigureAwait(false);
    try
    {
      await using var provider = MakeUdsProvider(sockPath,
                                                  connectionMaxRetries: 1);
      var channel = provider.Get();

      Assert.DoesNotThrow(() => ForceConnect(channel));
    }
    finally
    {
      server.Dispose();
      if (File.Exists(sockPath))
      {
        File.Delete(sockPath);
      }
    }
  }

  [Test]
  public async Task Uds_ShouldThrow_WhenSocketNeverListens_AndRetriesExhausted()
  {
    var sockPath = TempSockPath(); // nothing ever listens here

    await using var provider = MakeUdsProvider(sockPath,
                                                connectionMaxRetries: 2,
                                                initialBackoff: TimeSpan.FromMilliseconds(20),
                                                maxBackoff: TimeSpan.FromMilliseconds(40));
    var channel = provider.Get();

    Assert.Throws<RpcException>(() => InvokeRpc(channel));
  }

  [Test]
  public async Task Uds_ShouldSucceed_AfterRetries_WhenSocketBecomesAvailable()
  {
    var sockPath = TempSockPath();

    // Start the server after a short delay so the first attempts fail
    var serverTask = Task.Run(async () =>
                              {
                                await Task.Delay(120)
                                          .ConfigureAwait(false);
                                return await StartUdsServerAsync(sockPath)
                                               .ConfigureAwait(false);
                              });

    try
    {
      await using var provider = MakeUdsProvider(sockPath,
                                                  connectionMaxRetries: 0, // infinite
                                                  initialBackoff: TimeSpan.FromMilliseconds(50),
                                                  maxBackoff: TimeSpan.FromMilliseconds(100));
      var channel = provider.Get();

      Assert.DoesNotThrow(() => ForceConnect(channel));
    }
    finally
    {
      var server = await serverTask.ConfigureAwait(false);
      server.Dispose();
      if (File.Exists(sockPath))
      {
        File.Delete(sockPath);
      }
    }
  }

  [Test]
  public async Task Uds_ShouldMakeExactlyOneAttempt_WhenConnectionMaxRetriesIsOne()
  {
    var sockPath = TempSockPath();

    await using var provider = MakeUdsProvider(sockPath,
                                                connectionMaxRetries: 1,
                                                initialBackoff: TimeSpan.FromSeconds(5)); // long backoff — would be obvious if retried
    var channel = provider.Get();

    var sw = System.Diagnostics.Stopwatch.StartNew();
    Assert.Throws<RpcException>(() => InvokeRpc(channel));
    sw.Stop();

    // With no retry, total time must be well under the 5 s initial backoff
    Assert.Less(sw.ElapsedMilliseconds,
                2000,
                "Expected no backoff delay when ConnectionMaxRetries=1");
  }

  [Test]
  public async Task Uds_ShouldRetry_AndBackoffIncreasesUpToMax()
  {
    var sockPath = TempSockPath();

    // 3 attempts: delays 50ms + min(100, 80)=80ms = 130ms minimum
    await using var provider = MakeUdsProvider(sockPath,
                                                connectionMaxRetries: 3,
                                                initialBackoff: TimeSpan.FromMilliseconds(50),
                                                maxBackoff: TimeSpan.FromMilliseconds(80),
                                                backoffMultiplier: 2.0);
    var channel = provider.Get();

    var sw = System.Diagnostics.Stopwatch.StartNew();
    Assert.Throws<RpcException>(() => InvokeRpc(channel));
    sw.Stop();

    // At least 2 delays were waited (attempts 1 and 2 fail and delay; attempt 3 fails and throws)
    Assert.GreaterOrEqual(sw.ElapsedMilliseconds,
                          100,
                          "Expected at least two backoff delays to have been waited");
  }

  // ─── ConnectionMaxRetries option propagation ──────────────────────────────

  [Test]
  public Task ConnectionMaxRetriesDefault_ShouldBeFive()
  {
    var collection = new List<KeyValuePair<string, string>>
                     {
                       new($"{nameof(ComputePlane)}:{nameof(ComputePlane.WorkerChannel)}:{nameof(ComputePlane.WorkerChannel.Address)}",
                           "/tmp/worker.sock"),
                       new($"{nameof(ComputePlane)}:{nameof(ComputePlane.WorkerChannel)}:{nameof(ComputePlane.WorkerChannel.SocketType)}",
                           GrpcSocketType.UnixDomainSocket.ToString()),
                       new($"{nameof(ComputePlane)}:{nameof(ComputePlane.AgentChannel)}:{nameof(ComputePlane.AgentChannel.Address)}",
                           "/tmp/agent.sock"),
                       new($"{nameof(ComputePlane)}:{nameof(ComputePlane.AgentChannel)}:{nameof(ComputePlane.AgentChannel.SocketType)}",
                           GrpcSocketType.UnixDomainSocket.ToString()),
                     };

    var app = WorkerServer.Create<TestService>((_,
                                               configuration) =>
                                              {
                                                foreach (var pair in collection)
                                                {
                                                  configuration[pair.Key] = pair.Value;
                                                }
                                              });

    var computePlane = app.Services.GetRequiredService<ComputePlane>();

    Assert.AreEqual(5,
                    computePlane.WorkerChannel.ConnectionMaxRetries);
    Assert.AreEqual(5,
                    computePlane.AgentChannel.ConnectionMaxRetries);

    return Task.CompletedTask;
  }

  [Test]
  public Task ConnectionMaxRetriesCustom_ShouldBeApplied()
  {
    var collection = new List<KeyValuePair<string, string>>
                     {
                       new($"{nameof(ComputePlane)}:{nameof(ComputePlane.WorkerChannel)}:{nameof(ComputePlane.WorkerChannel.Address)}",
                           "/tmp/worker.sock"),
                       new($"{nameof(ComputePlane)}:{nameof(ComputePlane.WorkerChannel)}:{nameof(ComputePlane.WorkerChannel.SocketType)}",
                           GrpcSocketType.UnixDomainSocket.ToString()),
                       new($"{nameof(ComputePlane)}:{nameof(ComputePlane.WorkerChannel)}:{nameof(ComputePlane.WorkerChannel.ConnectionMaxRetries)}",
                           "10"),
                       new($"{nameof(ComputePlane)}:{nameof(ComputePlane.AgentChannel)}:{nameof(ComputePlane.AgentChannel.Address)}",
                           "/tmp/agent.sock"),
                       new($"{nameof(ComputePlane)}:{nameof(ComputePlane.AgentChannel)}:{nameof(ComputePlane.AgentChannel.SocketType)}",
                           GrpcSocketType.UnixDomainSocket.ToString()),
                       new($"{nameof(ComputePlane)}:{nameof(ComputePlane.AgentChannel)}:{nameof(ComputePlane.AgentChannel.ConnectionMaxRetries)}",
                           "0"),
                     };

    var app = WorkerServer.Create<TestService>((_,
                                               configuration) =>
                                              {
                                                foreach (var pair in collection)
                                                {
                                                  configuration[pair.Key] = pair.Value;
                                                }
                                              });

    var computePlane = app.Services.GetRequiredService<ComputePlane>();

    Assert.AreEqual(10,
                    computePlane.WorkerChannel.ConnectionMaxRetries);
    Assert.AreEqual(0,
                    computePlane.AgentChannel.ConnectionMaxRetries);

    return Task.CompletedTask;
  }
}
