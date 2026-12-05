// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.
// See the LICENSE file in the project root for more information.

#include "stdafx.h"
#include "beast/url_target.h"
#include "signalrclient/signalr_exception.h"

using namespace signalr;

TEST(url_target, http_uses_port_80_and_root_target)
{
    auto target = parse_url_target("http://example.com");
    ASSERT_FALSE(target.secure);
    ASSERT_EQ("example.com", target.host);
    ASSERT_EQ("80", target.port);
    ASSERT_EQ("example.com", target.host_header);
    ASSERT_EQ("/", target.target);
}

TEST(url_target, wss_uses_port_443)
{
    auto target = parse_url_target("wss://example.com/hub");
    ASSERT_TRUE(target.secure);
    ASSERT_EQ("443", target.port);
    ASSERT_EQ("example.com", target.host_header);
    ASSERT_EQ("/hub", target.target);
}

TEST(url_target, explicit_port_goes_into_host_header)
{
    auto target = parse_url_target("ws://localhost:5000/hub?id=abc&x=1");
    ASSERT_FALSE(target.secure);
    ASSERT_EQ("localhost", target.host);
    ASSERT_EQ("5000", target.port);
    ASSERT_EQ("localhost:5000", target.host_header);
    ASSERT_EQ("/hub?id=abc&x=1", target.target);
}

TEST(url_target, default_port_written_out_is_left_out_of_host_header)
{
    auto target = parse_url_target("https://example.com:443/negotiate");
    ASSERT_EQ("443", target.port);
    ASSERT_EQ("example.com", target.host_header);
}

TEST(url_target, ipv6_literal_resolves_without_brackets)
{
    auto target = parse_url_target("http://[::1]:8080/hub");
    ASSERT_EQ("::1", target.host);
    ASSERT_EQ("8080", target.port);
    ASSERT_EQ("[::1]:8080", target.host_header);
}

TEST(url_target, scheme_is_case_insensitive)
{
    ASSERT_TRUE(parse_url_target("HTTPS://example.com/").secure);
}

TEST(url_target, rejects_other_schemes)
{
    ASSERT_THROW(parse_url_target("ftp://example.com/"), signalr_exception);
}

TEST(url_target, rejects_relative_urls)
{
    ASSERT_THROW(parse_url_target("/hub"), signalr_exception);
}
