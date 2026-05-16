/*
 * SPDX-License-Identifier: GPL-3.0-or-later
 * Copyright (C) 2026 Pascal Schneider
 */

using EventHooks;

internal sealed class Unsubscriber<T>(
    TypedMutex<LinkedList<T>> list,
    LinkedListNode<T> node)
    : IAsyncDisposable
{
    private bool _disposed = false;

    public async ValueTask DisposeAsync(IGuard<LinkedList<T>> guard)
    {
        if (_disposed) return;

        _disposed = true;

        guard.Value.Remove(node);
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;

        _disposed = true;

        using var guard = await list.LockAsync();
        guard.Value.Remove(node);
    }
}