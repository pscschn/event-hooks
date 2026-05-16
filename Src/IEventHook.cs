/*
 * SPDX-License-Identifier: GPL-3.0-or-later
 * Copyright (C) 2026 Pascal Schneider
 */

namespace EventHooks;

public interface IEventHook : IAsyncDisposable
{
    public const int UnlimitedLifetime = -1;
    public const int DefaultLifetime = 1;
    public Guid? GroupId { get; }
    public ValueTask UnsubscribeAsync();
}