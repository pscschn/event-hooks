/*
 * SPDX-License-Identifier: GPL-3.0-or-later
 * Copyright (C) 2026 Pascal Schneider
 */

namespace EventHooks;

public interface IGuard<T> : IDisposable
{
    public abstract ref T Value { get; }
}

internal class TypedMutex<T>(T initial)
{
    private readonly SemaphoreSlim _lock = new(1, 1);
    private T _value = initial;

    public async Task<Guard> LockAsync()
    {
        await _lock.WaitAsync();
        return new Guard(this);
    }

    public struct Guard : IGuard<T>, IDisposable
    {
        private readonly TypedMutex<T> _parent;
        private bool _disposed;

        internal Guard(TypedMutex<T> parent) => (_parent, _disposed) = (parent, false);

        public readonly ref T Value
        {
            get
            {
                if (_disposed) throw new ObjectDisposedException(nameof(Guard));
                return ref _parent._value;
            }
        }

        public void Dispose()
        {
            if (_disposed) return;

            _disposed = true;
            _parent._lock.Release();
        }
    }
}