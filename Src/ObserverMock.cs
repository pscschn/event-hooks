/*
 * SPDX-License-Identifier: GPL-3.0-or-later
 * Copyright (C) 2026 Pascal Schneider
 */

namespace EventHooks;

public class ObserverMock<TEvent>(Func<TEvent, Task> handler)
    : IObserver<TEvent>
{
    public async Task HandleAsync(TEvent e)
    {
        await handler(e);
    }
}