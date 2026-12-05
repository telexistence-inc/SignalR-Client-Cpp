// Copyright (c) Telexistence Inc.
// Licensed under the MIT license. See LICENSE.txt in the project root for more information.

#pragma once

#include <string>

#ifndef SIGNALR_CLIENT_VERSION
#define SIGNALR_CLIENT_VERSION "dev"
#endif

namespace signalr
{
    inline const std::string& user_agent()
    {
        static const std::string value = "Microsoft SignalR C++ client/" SIGNALR_CLIENT_VERSION;
        return value;
    }
}
