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

@available(OSX 10.14, iOS 12.0, tvOS 12.0, watchOS 6.0, *)
class BaseChannel<ActiveSubstate: ActiveChannelSubstate>: Channel, ChannelCore {
    //    // This is really a constant (set in .init) but needs `self` to be constructed and therefore a `var`.
    //    // *Do not change* as this needs to accessed from arbitrary threads.
    private var _pipeline: ChannelPipeline!

    /// The `EventLoop` this `Channel` belongs to.
    internal let tsEventLoop: NIOTSEventLoop

    private let closePromise: EventLoopPromise<Void>

    internal let nwParametersConfigurator: (@Sendable (NWParameters) -> Void)?

    internal var parameters: NWParameters { fatalError("this must be overridden by sub class") }

    internal var nwOptions: NWOptionsProtocol { fatalError("this must be overridden by sub class") }

    /// The state of this connection channel.
    var state: ChannelState<ActiveSubstate> = .idle

    /// The active state, used for safely reporting the channel state across threads.
    private let isActive0 = ManagedAtomic(false)

    /// Whether a call to NWConnection.receive has been made, but the completion
    /// handler has not yet been invoked.
    internal var outstandingRead: Bool = false

    /// Any pending writes that have yet to be delivered to the network stack.
    internal var pendingWrites = CircularBuffer<PendingWrite>(initialCapacity: 8)

    /// An object to keep track of pending writes and manage our backpressure signaling.
    internal var _backpressureManager = BackpressureManager()

    /// The value of SO_REUSEADDR.
    internal var reuseAddress = false

    /// The value of SO_REUSEPORT.
    internal var reusePort = false

    /// The value of the allowLocalEndpointReuse option.
    internal var allowLocalEndpointReuse = false

    /// Whether to use peer-to-peer connectivity when connecting to Bonjour services.
    internal var enablePeerToPeer = false

    /// The default multipath service type.
    internal var multipathServiceType = NWParameters.MultipathServiceType.disabled

    /// The cache of the local and remote socket addresses. Must be accessed using _addressCacheLock.
    private var _addressCache = AddressCache(local: nil, remote: nil)

    internal var addressesCached: AddressCache {
        get {
            if self.eventLoop.inEventLoop {
                return self._addressCache
            } else {
                return self._offEventLoopLock.withLock {
                    self._addressCache
                }
            }
        }
        set {
            self._offEventLoopLock.withLock {
                self._addressCache = newValue
            }
        }
    }

    /// A lock that guards the _addressCache.
    private let _offEventLoopLock = NIOLock()

    /// The kinds of channel activation this channel supports
    internal var supportedActivationType: ActivationType { .connect }

    /// The `ByteBufferAllocator` for this `Channel`.
    public let allocator = ByteBufferAllocator()

    /// An `EventLoopFuture` that will complete when this channel is finally closed.
    final var closeFuture: EventLoopFuture<Void> {
        self.closePromise.futureResult
    }

    final var pipeline: ChannelPipeline {
        self._pipeline
    }

    final var localAddress: SocketAddress? {
        self.addressesCached.local
    }

    final var remoteAddress: SocketAddress? {
        self.addressesCached.remote
    }

    /// The parent `Channel` for this one, if any.
    public let parent: Channel?

    var isWritable: Bool { true }

    var isActive: Bool {
        self.isActive0.load(ordering: .relaxed)
    }

    final var _channelCore: any ChannelCore {
        self
    }

    final var eventLoop: any EventLoop {
        self.tsEventLoop
    }

    /// Whether this channel is currently closed. This is not necessary for the public
    /// API, it's just a convenient helper.
    internal var closed: Bool {
        switch self.state {
        case .inactive:
            return true
        case .idle, .registered, .activating, .active:
            return false
        }
    }

    /// Create a `NIOTSConnectionChannel` on a given `NIOTSEventLoop`.
    ///
    /// Note that `NIOTSConnectionChannel` objects cannot be created on arbitrary loops types.
    internal init(
        eventLoop: NIOTSEventLoop,
        parent: Channel? = nil,
        qos: DispatchQoS? = nil,
        nwParametersConfigurator: (@Sendable (NWParameters) -> Void)?
    ) {
        self.tsEventLoop = eventLoop
        self.closePromise = eventLoop.makePromise()
        self.parent = parent
        self.nwParametersConfigurator = nwParametersConfigurator

        // Must come last, as it requires self to be completely initialized.
        self._pipeline = ChannelPipeline(channel: self)
    }

    final public func getOption<Option: ChannelOption>(_ option: Option) -> EventLoopFuture<Option.Value> {
        if eventLoop.inEventLoop {
            return self.eventLoop.makeCompletedFuture(Result { try getOption0(option: option) })
        } else {
            return eventLoop.submit { try self.getOption0(option: option) }
        }
    }

    func getOption0<Option: ChannelOption>(option: Option) throws -> Option.Value {
        throw ChannelError.operationUnsupported
    }

    final public func setOption<Option: ChannelOption>(_ option: Option, value: Option.Value) -> EventLoopFuture<Void> {
        if self.eventLoop.inEventLoop {
            return self.eventLoop.makeCompletedFuture(Result { try setOption0(option: option, value: value) })
        } else {
            return self.eventLoop.submit { try self.setOption0(option: option, value: value) }
        }
    }

    func setOption0<Option: ChannelOption>(option: Option, value: Option.Value) throws {
        throw ChannelError.operationUnsupported
    }

    // MARK: ChannelCore
    func localAddress0() throws -> SocketAddress {
        fatalError("this must be overridden by sub class")
    }

    func remoteAddress0() throws -> SocketAddress {
        fatalError("this must be overridden by sub class")
    }

    public func register0(promise: EventLoopPromise<Void>?) {
        // TODO: does this need to do anything more than this?
        do {
            try self.state.register(eventLoop: self.tsEventLoop, channel: self)
            self.pipeline.fireChannelRegistered()
            promise?.succeed(())
        } catch {
            promise?.fail(error)
            self.close0(error: error, mode: .all, promise: nil)
        }
    }

    public func registerAlreadyConfigured0(promise: EventLoopPromise<Void>?) {
        do {
            try self.state.register(eventLoop: self.tsEventLoop, channel: self)
            self.pipeline.fireChannelRegistered()
            try self.state.beginActivating()
        } catch {
            promise?.fail(error)
            self.close0(error: error, mode: .all, promise: nil)
            return
        }

        // Ok, we are registered and ready to begin activating. Tell the channel: it must
        // call becomeActive0 directly.
        self.alreadyConfigured0(promise: promise)
    }

    public func bind0(to address: SocketAddress, promise: EventLoopPromise<Void>?) {
        self.activateWithType(type: .bind, to: NWEndpoint(fromSocketAddress: address), promise: promise)
    }

    public func bind0(to endpoint: NWEndpoint, promise: EventLoopPromise<Void>?) {
        self.activateWithType(type: .bind, to: endpoint, promise: promise)
    }

    public func connect0(to address: SocketAddress, promise: EventLoopPromise<Void>?) {
        self.activateWithType(type: .connect, to: NWEndpoint(fromSocketAddress: address), promise: promise)
    }

    public func connect0(to endpoint: NWEndpoint, promise: EventLoopPromise<Void>?) {
        self.activateWithType(type: .connect, to: endpoint, promise: promise)
    }

    func write0(_ data: NIOAny, promise: EventLoopPromise<Void>?) {
        promise?.fail(ChannelError.operationUnsupported)
    }

    func flush0() {

    }

    func read0() {

    }

    public func close0(error: Error, mode: CloseMode, promise: EventLoopPromise<Void>?) {
        switch mode {
        case .all:
            let oldState: ChannelState<ActiveSubstate>
            do {
                oldState = try self.state.becomeInactive()
            } catch let thrownError {
                promise?.fail(thrownError)
                return
            }

            self.isActive0.store(false, ordering: .relaxed)

            self.doClose0(error: error)

            switch oldState {
            case .active:
                self.pipeline.fireChannelInactive()
                fallthrough
            case .registered, .activating:
                self.tsEventLoop.deregister(self)
                self.pipeline.fireChannelUnregistered()
            case .idle:
                // If this was already idle we don't have anything to do.
                break
            case .inactive:
                preconditionFailure("Should be prevented by state machine")
            }

            // Next we fire the promise passed to this method.
            promise?.succeed(())

            // Now we schedule our final cleanup. We need to keep the channel pipeline alive for at least one more event
            // loop tick, as more work might be using it.
            self.eventLoop.execute {
                self.removeHandlers(pipeline: self.pipeline)
                self.closePromise.succeed(())
            }

        case .input:
            promise?.fail(ChannelError.operationUnsupported)

        case .output:
            self.doHalfClose0(error: error, promise: promise)
        }
    }

    func triggerUserOutboundEvent0(_ event: Any, promise: EventLoopPromise<Void>?) {
        promise?.fail(ChannelError.operationUnsupported)
    }

    func channelRead0(_ data: NIOAny) {

    }

    func errorCaught0(error: any Error) {

    }

    // MARK: -
    func beginActivating0(to: NWEndpoint, promise: EventLoopPromise<Void>?) {
        fatalError("this must be overridden by sub class")
    }

    func alreadyConfigured0(promise: EventLoopPromise<Void>?) {

    }

    func doClose0(error: any Error) {
        fatalError("this must be overridden by sub class")
    }

    func doHalfClose0(error: any Error, promise: EventLoopPromise<Void>?) {
        promise?.fail(ChannelError.operationUnsupported)
    }

    func readIfNeeded0() {

    }

    public func becomeActive0(promise: EventLoopPromise<Void>?) {
        // Here we crash if we cannot transition our state. That's because my understanding is that we
        // should not be able to hit this.
        do {
            try self.state.becomeActive()
        } catch {
            self.close0(error: error, mode: .all, promise: promise)
            return
        }

        self.isActive0.store(true, ordering: .relaxed)
        promise?.succeed(())
        self.pipeline.fireChannelActive()
        self.readIfNeeded0()
    }

    /// A helper to handle the fact that activation is mostly common across connect and bind, and that both are
    /// not supported by a single channel type.
    private func activateWithType(type: ActivationType, to endpoint: NWEndpoint, promise: EventLoopPromise<Void>?) {
        guard type == self.supportedActivationType else {
            promise?.fail(ChannelError.operationUnsupported)
            return
        }

        do {
            try self.state.beginActivating()
        } catch {
            promise?.fail(error)
            return
        }

        self.beginActivating0(to: endpoint, promise: promise)
    }
}

@available(iOS 12.0, macOS 10.14, tvOS 12.0, watchOS 6.0, *)
extension BaseChannel: @unchecked Sendable {}

@available(iOS 12.0, macOS 10.14, tvOS 12.0, watchOS 6.0, *)
extension BaseChannel {
    internal struct SynchronousOptions: NIOSynchronousChannelOptions {
        private let channel: BaseChannel<ActiveSubstate>

        fileprivate init(channel: BaseChannel<ActiveSubstate>) {
            self.channel = channel
        }

        public func setOption<Option: ChannelOption>(_ option: Option, value: Option.Value) throws {
            try self.channel.setOption0(option: option, value: value)
        }

        public func getOption<Option: ChannelOption>(_ option: Option) throws -> Option.Value {
            try self.channel.getOption0(option: option)
        }
    }

    public var syncOptions: NIOSynchronousChannelOptions? {
        SynchronousOptions(channel: self)
    }
}
#endif
