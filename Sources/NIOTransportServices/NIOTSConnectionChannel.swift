//===----------------------------------------------------------------------===//
//
// This source file is part of the SwiftNIO open source project
//
// Copyright (c) 2017-2021 Apple Inc. and the SwiftNIO project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of SwiftNIO project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

#if canImport(Network)
import Foundation
import NIOCore
import NIOConcurrencyHelpers
import NIOFoundationCompat
import NIOTLS
import Dispatch
import Network
import Security
import Atomics

/// Channel options for the connection channel.
@available(OSX 10.14, iOS 12.0, tvOS 12.0, watchOS 6.0, *)
struct TransportServicesChannelOptions {
    /// Whether autoRead is enabled for this channel.
    internal var autoRead: Bool = true

    /// Whether we support remote half closure. If not true, remote half closure will
    /// cause connection drops.
    internal var supportRemoteHalfClosure: Bool = false

    /// Whether this channel should wait for the connection to become active.
    internal var waitForActivity: Bool = true
}

internal struct AddressCache {
    // deliberately lets because they must always be updated together (so forcing `init` is useful).
    let local: SocketAddress?
    let remote: SocketAddress?

    init(local: SocketAddress?, remote: SocketAddress?) {
        self.local = local
        self.remote = remote
    }
}

/// A structure that manages backpressure signaling on this channel.
@available(OSX 10.14, iOS 12.0, tvOS 12.0, watchOS 6.0, *)
internal struct BackpressureManager {
    /// Whether the channel is writable, given the current watermark state.
    ///
    /// This is an atomic only because the channel writability flag needs to be safe to access from multiple
    /// threads. All activity in this structure itself is expected to be thread-safe.
    ///
    /// All code that operates on this atomic uses load/store, not compareAndSwap. This is because we know
    /// that this atomic is only ever written from one thread: the event loop thread. All unsynchronized
    /// access is only reading. As a result, we don't have racing writes, and don't need CAS. This is good,
    /// because in most cases these loads/stores will be free, as the user will never actually check the
    /// channel writability from another thread, meaning this cache line is uncontended. CAS is never free:
    /// it always has some substantial runtime cost over loads/stores.
    let writable = ManagedAtomic(true)

    /// The number of bytes outstanding on the network.
    private var outstandingBytes: Int = 0

    /// The watermarks currently configured by the user.
    private(set) var waterMarks = ChannelOptions.Types.WriteBufferWaterMark(low: 32 * 1024, high: 64 * 1024)

    /// Adds `newBytes` to the queue of outstanding bytes, and returns whether this
    /// has caused a writability change.
    ///
    /// - parameters:
    ///     - newBytes: the number of bytes queued to send, but not yet sent.
    /// - returns: Whether the state changed.
    mutating func writabilityChanges(whenQueueingBytes newBytes: Int) -> Bool {
        self.outstandingBytes += newBytes
        if self.outstandingBytes > self.waterMarks.high && self.writable.load(ordering: .relaxed) {
            self.writable.store(false, ordering: .relaxed)
            return true
        }

        return false
    }

    /// Removes `sentBytes` from the queue of outstanding bytes, and returns whether this
    /// has caused a writability change.
    ///
    /// - parameters:
    ///     - newBytes: the number of bytes sent to the network.
    /// - returns: Whether the state changed.
    mutating func writabilityChanges(whenBytesSent sentBytes: Int) -> Bool {
        self.outstandingBytes -= sentBytes
        if self.outstandingBytes < self.waterMarks.low && !self.writable.load(ordering: .relaxed) {
            self.writable.store(true, ordering: .relaxed)
            return true
        }

        return false
    }

    /// Updates the watermarks to `waterMarks`, and returns whether this change has changed the
    /// writability state of the channel.
    ///
    /// - parameters:
    ///     - waterMarks: The new waterMarks to use.
    /// - returns: Whether the state changed.
    mutating func writabilityChanges(
        whenUpdatingWaterMarks waterMarks: ChannelOptions.Types.WriteBufferWaterMark
    ) -> Bool {
        let writable = self.writable.load(ordering: .relaxed)
        self.waterMarks = waterMarks

        if writable && self.outstandingBytes > self.waterMarks.high {
            self.writable.store(false, ordering: .relaxed)
            return true
        } else if !writable && self.outstandingBytes < self.waterMarks.low {
            self.writable.store(true, ordering: .relaxed)
            return true
        }

        return false
    }
}

@available(iOS 12.0, macOS 10.14, tvOS 12.0, watchOS 6.0, *)
/// A TCP connection may be fully open or partially open. In the fully open state, both
/// peers may send data. In the partially open states, only one of the two peers may send
/// data.
///
/// We keep track of this to manage the half-closure state of the TCP connection.
enum TCPSubstate: NWConnectionSubstate {
    /// Both peers may send.
    case open

    /// This end of the connection has sent a FIN. We may only receive data.
    case halfClosedLocal

    /// The remote peer has sent a FIN. We may still send data, but cannot expect to
    /// receive more.
    case halfClosedRemote

    /// The channel is "active", but there can be no forward momentum here. The only valid
    /// thing to do in this state is drop the channel.
    case closed

    init() {
        self = .open
    }

    static func closeInput(state: inout ChannelState<TCPSubstate>) throws {
        switch state {
        case .active(.open):
            state = .active(.halfClosedRemote)
        case .active(.halfClosedLocal):
            state = .active(.closed)
        case .idle, .registered, .activating, .active(.halfClosedRemote), .active(.closed), .inactive:
            throw NIOTSErrors.InvalidChannelStateTransition()
        }
    }

    static func closeOutput(state: inout ChannelState<TCPSubstate>) throws {
        switch state {
        case .active(.open):
            state = .active(.halfClosedLocal)
        case .active(.halfClosedRemote):
            state = .active(.closed)
        case .active(.halfClosedLocal), .active(.closed):
            // This is a special case for closing the output, as it's user-controlled. If they already
            // closed it, we want to throw a special error to tell them.
            throw ChannelError.outputClosed
        case .idle, .registered, .activating, .inactive:
            throw NIOTSErrors.InvalidChannelStateTransition()
        }
    }
}

@available(iOS 12.0, macOS 10.14, tvOS 12.0, watchOS 6.0, *)
internal final class NIOTSConnectionChannel: BaseConnectionChannel<TCPSubstate> {

    private let tlsOptions: NWProtocolTLS.Options?

    private let tcpOptions: NWProtocolTCP.Options

    override var parameters: NWParameters {
        let parameters = NWParameters(tls: self.tlsOptions, tcp: self.tcpOptions)
        self.nwParametersConfigurator?(parameters)
        return parameters
    }

    override var nwOptions: NWOptionsProtocol { tcpOptions }

    // MARK:- Implementations of state management for the channel.
    /// Whether the inbound side of the connection is still open.
    override var _inboundStreamOpen: Bool {
        switch self.state {
        case .active(.open), .active(.halfClosedLocal):
            return true
        case .idle, .registered, .activating, .active, .inactive:
            return false
        }
    }

    init(
        eventLoop: NIOTSEventLoop,
        parent: (any Channel)? = nil,
        qos: DispatchQoS? = nil,
        minimumIncompleteReceiveLength: Int = 1,
        maximumReceiveLength: Int = 8192,
        tcpOptions: NWProtocolTCP.Options,
        tlsOptions: NWProtocolTLS.Options?,
        recvAllocator: any RecvByteBufferAllocator = AdaptiveRecvByteBufferAllocator(),
        nwParametersConfigurator: (@Sendable (NWParameters) -> Void)?
    ) {
        self.tlsOptions = tlsOptions
        self.tcpOptions = tcpOptions
        super.init(
            eventLoop: eventLoop,
            parent: parent,
            qos: qos,
            minimumIncompleteReceiveLength: minimumIncompleteReceiveLength,
            maximumReceiveLength: maximumReceiveLength,
            recvAllocator: recvAllocator,
            nwParametersConfigurator: nwParametersConfigurator
        )
    }

    init(
        wrapping connection: NWConnection,
        on eventLoop: NIOTSEventLoop,
        parent: Channel? = nil,
        qos: DispatchQoS? = nil,
        minimumIncompleteReceiveLength: Int = 1,
        maximumReceiveLength: Int = 8192,
        tcpOptions: NWProtocolTCP.Options,
        tlsOptions: NWProtocolTLS.Options?,
        recvAllocator: RecvByteBufferAllocator = AdaptiveRecvByteBufferAllocator(),
        nwParametersConfigurator: (@Sendable (NWParameters) -> Void)?
    ) {
        self.tcpOptions = tcpOptions
        self.tlsOptions = tlsOptions
        super.init(
            wrapping: connection,
            on: eventLoop,
            parent: parent,
            qos: qos,
            minimumIncompleteReceiveLength: minimumIncompleteReceiveLength,
            maximumReceiveLength: maximumReceiveLength,
            recvAllocator: recvAllocator,
            nwParametersConfigurator: nwParametersConfigurator
        )
    }
}

public struct NIOTSConnectionNotInitialized: Error, Hashable {
    public init() {}
}

public struct NIOTSChannelIsNotANIOTSConnectionChannel: Error, Hashable {
    public init() {}
}

@available(OSX 10.14, iOS 12.0, tvOS 12.0, watchOS 6.0, *)
extension NIOTSConnectionChannel {
    fileprivate func metadata(definition: NWProtocolDefinition) throws -> NWProtocolMetadata? {
        guard let connection = self.connection else {
            throw NIOTSConnectionNotInitialized()
        }
        return connection.metadata(definition: definition)
    }
}

@available(OSX 10.14, iOS 12.0, tvOS 12.0, watchOS 6.0, *)
extension Channel {
    /// Retrieves the metadata for a specific protocol from the underlying ``NWConnection``
    /// - Throws: If `self` isn't a `NIOTS` channel with a `NWConnection` this method will throw
    /// ``NIOTSChannelIsNotATransportServicesChannel`` or ``NIOTSConnectionNotInitialized``.
    public func getMetadata(definition: NWProtocolDefinition) -> EventLoopFuture<NWProtocolMetadata?> {
        guard let channel = self as? NIOTSConnectionChannel else {
            return self.eventLoop.makeFailedFuture(NIOTSChannelIsNotANIOTSConnectionChannel())
        }
        if self.eventLoop.inEventLoop {
            return self.eventLoop.makeCompletedFuture {
                try channel.metadata(definition: definition)
            }
        } else {
            return self.eventLoop.submit {
                try channel.metadata(definition: definition)
            }
        }
    }

    /// Retrieves the metadata for a specific protocol from the underlying ``NWConnection``
    /// - Precondition: Must be called on the `EventLoop` the `Channel` is running on.
    /// - Throws: If `self` isn't a `NIOTS` channel with a `NWConnection` this method will throw
    /// ``NIOTSChannelIsNotATransportServicesChannel`` or ``NIOTSConnectionNotInitialized``.
    public func getMetadataSync(
        definition: NWProtocolDefinition,
        file: StaticString = #fileID,
        line: UInt = #line
    ) throws -> NWProtocolMetadata? {
        self.eventLoop.preconditionInEventLoop(file: file, line: line)
        guard let channel = self as? NIOTSConnectionChannel else {
            throw NIOTSChannelIsNotANIOTSConnectionChannel()
        }
        return try channel.metadata(definition: definition)
    }
}

@available(OSX 10.14, iOS 12.0, tvOS 12.0, watchOS 6.0, *)
extension NIOTSConnectionChannel: @unchecked Sendable {}

#endif
