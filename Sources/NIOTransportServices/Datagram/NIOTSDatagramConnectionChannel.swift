//===----------------------------------------------------------------------===//
//
// This source file is part of the SwiftNIO open source project
//
// Copyright (c) 2020-2023 Apple Inc. and the SwiftNIO project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of SwiftNIO project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

#if canImport(Network)
import Atomics
import Foundation
import NIOCore
import NIOConcurrencyHelpers
import NIOFoundationCompat
import NIOTLS
import Dispatch
import Network
import Security

@available(iOS 12.0, macOS 10.14, tvOS 12.0, watchOS 6.0, *)
enum UDPSubstate: NWConnectionSubstate {
    case open, closed

    init() {
        self = .open
    }

    static func closeInput(state: inout ChannelState<UDPSubstate>) throws {
        throw NIOTSErrors.InvalidChannelStateTransition()
    }

    static func closeOutput(state: inout ChannelState<UDPSubstate>) throws {
        throw NIOTSErrors.InvalidChannelStateTransition()
    }
}

@available(OSX 10.14, iOS 12.0, tvOS 12.0, watchOS 6.0, *)
internal final class NIOTSDatagramConnectionChannel: BaseConnectionChannel<UDPSubstate>, @unchecked Sendable {

    /// The UDP options for this connection.
    private let udpOptions: NWProtocolUDP.Options

    override var nwOptions: NWOptionsProtocol { udpOptions }

    /// The TLS options for this connection, if any.
    private var tlsOptions: NWProtocolTLS.Options?

    override var parameters: NWParameters {
        let parameters = NWParameters(dtls: self.tlsOptions, udp: self.udpOptions)
        self.nwParametersConfigurator?(parameters)
        return parameters
    }

    override var _inboundStreamOpen: Bool {
        switch self.state {
        case .active(.open):
            return true
        case .idle, .registered, .activating, .active, .inactive:
            return false
        }
    }

    /// Create a `NIOTSDatagramConnectionChannel` on a given `NIOTSEventLoop`.
    ///
    /// Note that `NIOTSDatagramConnectionChannel` objects cannot be created on arbitrary loops types.
    init(
        eventLoop: NIOTSEventLoop,
        parent: (any Channel)? = nil,
        qos: DispatchQoS? = nil,
        minimumIncompleteReceiveLength: Int = 1,
        maximumReceiveLength: Int = 8192,
        udpOptions: NWProtocolUDP.Options,
        tlsOptions: NWProtocolTLS.Options?,
        recvAllocator: any RecvByteBufferAllocator = AdaptiveRecvByteBufferAllocator(),
        nwParametersConfigurator: (@Sendable (NWParameters) -> Void)?
    ) {
        self.udpOptions = udpOptions
        self.tlsOptions = tlsOptions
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
        udpOptions: NWProtocolUDP.Options,
        tlsOptions: NWProtocolTLS.Options?,
        recvAllocator: RecvByteBufferAllocator = AdaptiveRecvByteBufferAllocator(),
        nwParametersConfigurator: (@Sendable (NWParameters) -> Void)?
    ) {
        self.udpOptions = udpOptions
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
#endif
