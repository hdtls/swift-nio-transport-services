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

/// An object that conforms to this protocol represents the substate of a channel in the
/// active state. This can be used to provide more fine-grained tracking of states
/// within the active state of a channel. Example uses include for tracking TCP half-closure
/// state in a TCP stream channel.
@available(OSX 10.14, iOS 12.0, tvOS 12.0, watchOS 6.0, *)
internal protocol ActiveChannelSubstate: Sendable {
    /// Create the substate in its default initial state.
    init()
}

/// A state machine enum that tracks the state of the connection channel.
@available(OSX 10.14, iOS 12.0, tvOS 12.0, watchOS 6.0, *)
internal enum ChannelState<ActiveSubstate: ActiveChannelSubstate> {
    case idle
    case registered
    case activating
    case active(ActiveSubstate)
    case inactive

    /// Unlike every other one of these methods, this one has a side-effect. This is because
    /// it's impossible to correctly be in the reigstered state without verifying that
    /// registration has occurred.
    mutating func register(eventLoop: NIOTSEventLoop, channel: Channel) throws {
        guard case .idle = self else {
            throw NIOTSErrors.InvalidChannelStateTransition()
        }
        try eventLoop.register(channel)
        self = .registered
    }

    mutating func beginActivating() throws {
        guard case .registered = self else {
            throw NIOTSErrors.InvalidChannelStateTransition()
        }
        self = .activating
    }

    mutating func becomeActive() throws {
        guard case .activating = self else {
            throw NIOTSErrors.InvalidChannelStateTransition()
        }
        self = .active(ActiveSubstate())
    }

    mutating func becomeInactive() throws -> ChannelState {
        let oldState = self

        switch self {
        case .idle, .registered, .activating, .active:
            self = .inactive
        case .inactive:
            // In this state we're already closed.
            throw ChannelError.alreadyClosed
        }

        return oldState
    }
}

/// The kinds of activation that a channel may support.
@available(OSX 10.14, iOS 12.0, tvOS 12.0, watchOS 6.0, *)
internal enum ActivationType {
    case connect
    case bind
}
#endif
