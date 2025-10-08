//===----------------------------------------------------------------------===//
//
// This source file is part of the SwiftNIO open source project
//
// Copyright (c) 2023 Apple Inc. and the SwiftNIO project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of SwiftNIO project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

#if canImport(Network)
import Network

/// Listener channels do not have active substates: they are either active or they
/// are not.
enum ListenerActiveSubstate: ActiveChannelSubstate {
    case active

    init() {
        self = .active
    }
}

@available(OSX 10.14, iOS 12.0, tvOS 12.0, watchOS 6.0, *)
enum ProtocolOptions {
    case tcp(NWProtocolTCP.Options)
    case udp(NWProtocolUDP.Options)
}
#endif
