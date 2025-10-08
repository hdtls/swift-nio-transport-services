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
import NIOCore
import Dispatch
import Network

@available(iOS 12.0, macOS 10.14, tvOS 12.0, watchOS 6.0, *)
class BaseListenerChannel<ChildChannelActiveSubstate: NWConnectionSubstate>: BaseChannel<ListenerActiveSubstate> {

    /// The underlying `NWListener` that this `Channel` wraps. This is only non-nil
    /// after the initial connection attempt has been made.
    var nwListener: NWListener?

    /// The TLS options for this listener.
    let tlsOptions: NWProtocolTLS.Options?

    /// The `DispatchQueue` that socket events for this connection will be dispatched onto.
    let connectionQueue: DispatchQueue

    /// An `EventLoopPromise` that will be succeeded or failed when a bind attempt succeeds or fails.
    var bindPromise: EventLoopPromise<Void>?

    /// The kinds of channel activation this channel supports
    override var supportedActivationType: ActivationType { .bind }

    /// Whether autoRead is enabled for this channel.
    var autoRead: Bool = true

    /// The event loop group to use for child channels.
    let childLoopGroup: EventLoopGroup

    /// The QoS to use for child channels.
    let childChannelQoS: DispatchQoS?

    /// The TLS options to use for child channels.
    let childTLSOptions: NWProtocolTLS.Options?

    /// A customization point for each child's `NWParameters`.
    let childNWParametersConfigurator: (@Sendable (NWParameters) -> Void)?

    /// The protocol level options for this listener.
    var protocolOptions: ProtocolOptions

    /// The protocol level options to use for child channels.
    var childProtocolOptions: ProtocolOptions

    init(
        eventLoop: NIOTSEventLoop,
        qos: DispatchQoS? = nil,
        protocolOptions: ProtocolOptions,
        tlsOptions: NWProtocolTLS.Options?,
        nwParametersConfigurator: (@Sendable (NWParameters) -> Void)?,
        childLoopGroup: EventLoopGroup,
        childChannelQoS: DispatchQoS?,
        childProtocolOptions: ProtocolOptions,
        childTLSOptions: NWProtocolTLS.Options?,
        childNWParametersConfigurator: (@Sendable (NWParameters) -> Void)?
    ) {
        self.connectionQueue = eventLoop.channelQueue(label: "nio.transportservices.listenerchannel", qos: qos)
        self.protocolOptions = protocolOptions
        self.tlsOptions = tlsOptions
        self.childLoopGroup = childLoopGroup
        self.childChannelQoS = childChannelQoS
        self.childProtocolOptions = childProtocolOptions
        self.childTLSOptions = childTLSOptions
        self.childNWParametersConfigurator = childNWParametersConfigurator

        super.init(eventLoop: eventLoop, parent: nil, qos: qos, nwParametersConfigurator: nwParametersConfigurator)
    }

    convenience init(
        wrapping listener: NWListener,
        eventLoop: NIOTSEventLoop,
        qos: DispatchQoS? = nil,
        protocolOptions: ProtocolOptions,
        tlsOptions: NWProtocolTLS.Options?,
        nwParametersConfigurator: (@Sendable (NWParameters) -> Void)?,
        childLoopGroup: EventLoopGroup,
        childChannelQoS: DispatchQoS?,
        childProtocolOptions: ProtocolOptions,
        childTLSOptions: NWProtocolTLS.Options?,
        childNWParametersConfigurator: (@Sendable (NWParameters) -> Void)?
    ) {
        self.init(
            eventLoop: eventLoop,
            qos: qos,
            protocolOptions: protocolOptions,
            tlsOptions: tlsOptions,
            nwParametersConfigurator: nwParametersConfigurator,
            childLoopGroup: childLoopGroup,
            childChannelQoS: childChannelQoS,
            childProtocolOptions: childProtocolOptions,
            childTLSOptions: childTLSOptions,
            childNWParametersConfigurator: childNWParametersConfigurator
        )
        self.nwListener = listener
    }

    func newConnectionHandler(connection: NWConnection) {
        fatalError("This function must be overridden by the subclass")
    }

    override func getOption0<Option: ChannelOption>(option: Option) throws -> Option.Value {
        self.eventLoop.preconditionInEventLoop()

        guard !self.closed else {
            throw ChannelError.ioOnClosedChannel
        }

        if #available(macOS 14.0, iOS 17.0, watchOS 10.0, tvOS 17.0, *) {
            switch option {
            case is NIOTSChannelOptions.Types.NIOTSListenerOption:
                return self.nwListener as! Option.Value
            default:
                // Fallthrough to non-restricted options
                ()
            }
        }

        switch option {
        case is ChannelOptions.Types.AutoReadOption:
            return autoRead as! Option.Value
        case let optionValue as ChannelOptions.Types.SocketOption:
            // SO_REUSEADDR and SO_REUSEPORT are handled here.
            switch (optionValue.level, optionValue.name) {
            case (SOL_SOCKET, SO_REUSEADDR):
                return Int32(self.reuseAddress ? 1 : 0) as! Option.Value
            case (SOL_SOCKET, SO_REUSEPORT):
                return Int32(self.reusePort ? 1 : 0) as! Option.Value
            default:
                switch protocolOptions {
                case .tcp(let protocolOptions):
                    return try protocolOptions.valueFor(socketOption: optionValue) as! Option.Value
                case .udp(let protocolOptions):
                    return try protocolOptions.valueFor(socketOption: optionValue) as! Option.Value
                }
            }
        case is NIOTSChannelOptions.Types.NIOTSEnablePeerToPeerOption:
            return self.enablePeerToPeer as! Option.Value
        case is NIOTSChannelOptions.Types.NIOTSAllowLocalEndpointReuse:
            return self.allowLocalEndpointReuse as! Option.Value
        case is NIOTSChannelOptions.Types.NIOTSMultipathOption:
            return self.multipathServiceType as! Option.Value
        default:
            fatalError("option \(option) not supported")
        }
    }

    override func setOption0<Option: ChannelOption>(option: Option, value: Option.Value) throws {
        self.eventLoop.preconditionInEventLoop()

        guard !self.closed else {
            throw ChannelError.ioOnClosedChannel
        }

        // TODO: Many more channel options, both from NIO and Network.framework.
        switch option {
        case is ChannelOptions.Types.AutoReadOption:
            // AutoRead is currently mandatory for TS listeners.
            if value as! ChannelOptions.Types.AutoReadOption.Value == false {
                throw ChannelError.operationUnsupported
            }
        case let optionValue as ChannelOptions.Types.SocketOption:
            // SO_REUSEADDR and SO_REUSEPORT are handled here.
            switch (optionValue.level, optionValue.name) {
            case (SOL_SOCKET, SO_REUSEADDR):
                self.reuseAddress = (value as! SocketOptionValue) != Int32(0)
            case (SOL_SOCKET, SO_REUSEPORT):
                self.reusePort = (value as! SocketOptionValue) != Int32(0)
            default:
                // We can set it here like this, because these are reference types
                switch protocolOptions {
                case .tcp(let protocolOptions):
                    try protocolOptions.applyChannelOption(option: optionValue, value: value as! SocketOptionValue)
                case .udp(let protocolOptions):
                    try protocolOptions.applyChannelOption(option: optionValue, value: value as! SocketOptionValue)
                }
            }
        case is NIOTSChannelOptions.Types.NIOTSEnablePeerToPeerOption:
            self.enablePeerToPeer = value as! NIOTSChannelOptions.Types.NIOTSEnablePeerToPeerOption.Value
        case is NIOTSChannelOptions.Types.NIOTSAllowLocalEndpointReuse:
            self.allowLocalEndpointReuse = value as! NIOTSChannelOptions.Types.NIOTSAllowLocalEndpointReuse.Value
        case is NIOTSChannelOptions.Types.NIOTSMultipathOption:
            self.multipathServiceType = value as! NIOTSChannelOptions.Types.NIOTSMultipathOption.Value
        default:
            fatalError("option \(option) not supported")
        }
    }

    override func alreadyConfigured0(promise: EventLoopPromise<Void>?) {
        guard let listener = nwListener else {
            promise?.fail(NIOTSErrors.NotPreConfigured())
            return
        }

        guard case .setup = listener.state else {
            promise?.fail(NIOTSErrors.NotPreConfigured())
            return
        }
        self.bindPromise = promise
        listener.stateUpdateHandler = self.stateUpdateHandler(newState:)
        listener.newConnectionHandler = self.newConnectionHandler(connection:)
        listener.start(queue: self.connectionQueue)
    }

    public override func localAddress0() throws -> SocketAddress {
        guard let listener = self.nwListener else {
            throw ChannelError.ioOnClosedChannel
        }

        guard let localEndpoint = listener.parameters.requiredLocalEndpoint else {
            throw NIOTSErrors.UnableToResolveEndpoint()
        }

        var address = try SocketAddress(fromNWEndpoint: localEndpoint)

        // If we were asked to bind port 0, we need to update that.
        if let port = address.port, port == 0 {
            // We were. Let's ask Network.framework what we got. Nothing is an unacceptable answer.
            guard let actualPort = listener.port else {
                throw NIOTSErrors.UnableToResolveEndpoint()
            }
            address.newPort(actualPort.rawValue)
        }

        return address
    }

    public override func remoteAddress0() throws -> SocketAddress {
        throw ChannelError.operationUnsupported
    }

    override func beginActivating0(to target: NWEndpoint, promise: EventLoopPromise<Void>?) {
        assert(self.bindPromise == nil)
        self.bindPromise = promise

        let parameters: NWParameters

        switch protocolOptions {
        case .tcp(let tcpOptions):
            parameters = .init(tls: self.tlsOptions, tcp: tcpOptions)
        case .udp(let udpOptions):
            parameters = .init(dtls: self.tlsOptions, udp: udpOptions)
        }

        // If we have a target that is not for a Bonjour service, we treat this as a request for
        // a specific local endpoint. That gets configured on the parameters. If this is a bonjour
        // endpoint, we deal with that later, though if it has requested a specific interface we
        // set that now.
        switch target {
        case .hostPort, .unix:
            parameters.requiredLocalEndpoint = target
        case .service(_, _, _, let interface):
            parameters.requiredInterface = interface
        default:
            // We can't use `@unknown default` and explicitly list cases we know about since they
            // would require availability checks within the switch statement (`.url` was added in
            // macOS 10.15).
            ()
        }

        // Network.framework munges REUSEADDR and REUSEPORT together, so we turn this on if we need
        // either or it's been explicitly set.
        parameters.allowLocalEndpointReuse = self.reuseAddress || self.reusePort || self.allowLocalEndpointReuse

        parameters.includePeerToPeer = self.enablePeerToPeer

        parameters.multipathServiceType = self.multipathServiceType

        self.nwParametersConfigurator?(parameters)

        let listener: NWListener
        do {
            listener = try NWListener(using: parameters)
        } catch {
            self.close0(error: error, mode: .all, promise: nil)
            return
        }

        if case .service(let name, let type, let domain, _) = target {
            // Ok, now we deal with Bonjour.
            listener.service = NWListener.Service(name: name, type: type, domain: domain)
        }

        listener.stateUpdateHandler = self.stateUpdateHandler(newState:)
        listener.newConnectionHandler = self.newConnectionHandler(connection:)

        // Ok, state is ready. Let's go!
        self.nwListener = listener
        listener.start(queue: self.connectionQueue)
    }

    public override func doClose0(error: Error) {
        // Step 1: tell the networking stack (if created) that we're done.
        if let listener = self.nwListener {
            listener.cancel()
        }

        // Step 2: fail any pending bind promise.
        if let pendingBind = self.bindPromise {
            self.bindPromise = nil
            pendingBind.fail(error)
        }
    }

    public override func triggerUserOutboundEvent0(_ event: Any, promise: EventLoopPromise<Void>?) {
        switch event {
        case let x as NIOTSNetworkEvents.BindToNWEndpoint:
            self.bind0(to: x.endpoint, promise: promise)
        default:
            promise?.fail(ChannelError.operationUnsupported)
        }
    }

    public override func channelRead0(_ data: NIOAny) {
        self.eventLoop.assertInEventLoop()

        let channel = self.unwrapData(data, as: BaseConnectionChannel<ChildChannelActiveSubstate>.self)
        let p: EventLoopPromise<Void> = channel.eventLoop.makePromise()
        channel.eventLoop.execute {
            channel.registerAlreadyConfigured0(promise: p)
            p.futureResult.whenFailure { (_: Error) in
                channel.close(promise: nil)
            }
        }
    }

    /// Called by the underlying `NWListener` when its state has changed.
    private func stateUpdateHandler(newState: NWListener.State) {
        switch newState {
        case .setup:
            preconditionFailure("Should not be told about this state.")
        case .waiting:
            break
        case .ready:
            // Transitioning to ready means the bind succeeded. Hooray!
            self.bindComplete0()
        case .cancelled:
            // This is the network telling us we're closed. We don't need to actually do anything here
            // other than check our state is ok.
            assert(self.closed)
            self.nwListener = nil
        case .failed(let err):
            // The connection has failed for some reason.
            self.close0(error: err, mode: .all, promise: nil)
        default:
            // This clause is here to help the compiler out: it's otherwise not able to
            // actually validate that the switch is exhaustive. Trust me, it is.
            fatalError("Unreachable")
        }
    }

    /// Make the channel active.
    private func bindComplete0() {
        let promise = self.bindPromise
        self.bindPromise = nil

        // Before becoming active, update the cached addresses. Remote is always nil.
        let localAddress = try? self.localAddress0()

        self.addressesCached = AddressCache(local: localAddress, remote: nil)

        self.becomeActive0(promise: promise)
    }
}

@available(iOS 12.0, macOS 10.14, tvOS 12.0, watchOS 6.0, *)
extension BaseListenerChannel: @unchecked Sendable {}
#endif
