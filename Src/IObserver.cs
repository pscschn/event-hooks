/*
 * SPDX-License-Identifier: GPL-3.0-or-later
 * Copyright (C) 2026 Pascal Schneider
 */

namespace EventHooks;

public interface IObserverBase;

public interface IObserver<in T> : IObserverBase
{
    Task HandleAsync(T e);
}