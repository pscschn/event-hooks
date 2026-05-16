/*
 * SPDX-License-Identifier: GPL-3.0-or-later
 * Copyright (C) 2026 Pascal Schneider
 */

namespace EventHooks;

internal record struct EventHookCtx<TEvent>(
    Func<TEvent, Task>? Callback,
    Func<Exception?, Task>? ErrorCallback,
    Func<TEvent, bool>? Predicate,
    Guid? GroupId,
    int Lifetime
);

public abstract class EventHook<TEvent>
    : IEventHook, IAsyncDisposable
{
    internal Unsubscriber<IEventHook>? Unsubscriber { get; set; }
    private readonly Func<TEvent, bool>? _predicate;
    private readonly Func<TEvent, Task>? _callback;
    private readonly Func<Exception?, Task>? _errorCallback;

    private bool _disposed = false;
    private int Lifetime = IEventHook.DefaultLifetime;

    public readonly Guid Id = Guid.NewGuid();

    public Guid? GroupId { get; }

    internal EventHook(EventHookCtx<TEvent> ctx)
    {
        _callback = ctx.Callback;
        _predicate = ctx.Predicate;
        GroupId = ctx.GroupId;
        Lifetime = ctx.Lifetime;
        _errorCallback = ctx.ErrorCallback;
    }

    public async ValueTask UnsubscribeAsync()
    {
        await DisposeAsync();
    }

    private async Task InvokeAsync(TEvent e, Exception? ex = null, IGuard<LinkedList<IEventHook>>? guard = null)
    {
        if (_disposed)
        {
            throw new ObjectDisposedException(nameof(EventHook<>));
        }

        try
        {
            if (_predicate != null && !_predicate(e)) return;

            if (_callback != null)
            {
                await _callback.Invoke(e);
            }

            if (ex != null && _errorCallback != null)
            {
                await _errorCallback.Invoke(ex);
            }
        }
        catch
        {
        }

        await ReduceLifetimeAsync(guard);
    }


    internal static async Task InvokeAllAsync<T, TTEvent>(LinkedList<IEventHook> hooks,
        TTEvent e,
        Exception? ex = null,
        Guid? groupId = null,
        IGuard<LinkedList<IEventHook>>? guard = null
    ) where T : EventHook<TTEvent>
        where TTEvent : class
    {
        LinkedListNode<IEventHook>? node = hooks.Last;

        do
        {
            if (node?.Value is not T hook) continue;

            if ((groupId == null || hook.GroupId == groupId)
                && hook is T cast
                && !cast._disposed)
            {
                await cast.InvokeAsync(e, ex, guard);
            }
        } while ((node = node?.Previous) != null);
    }

    internal async ValueTask ReduceLifetimeAsync(IGuard<LinkedList<IEventHook>>? guard = null)
    {
        if (Lifetime != IEventHook.UnlimitedLifetime && --Lifetime == 0)
        {
            await DisposeAsync(guard);
        }
    }


    internal async ValueTask DisposeAsync(IGuard<LinkedList<IEventHook>>? guard = null)
    {
        if (_disposed) return;
        _disposed = true;

        if (Unsubscriber == null) return;
        if (guard == null)
        {
            await Unsubscriber.DisposeAsync();
            return;
        }

        await Unsubscriber.DisposeAsync(guard);
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        if (Unsubscriber == null) return;
        await Unsubscriber.DisposeAsync();
    }
}