/*
 * SPDX-License-Identifier: GPL-3.0-or-later
 * Copyright (C) 2026 Pascal Schneider
 */

namespace EventHooks;

internal class OnErrorEventHook<T>(EventHookCtx<T> ctx) : EventHook<T>(ctx);

internal class OnPublishedEventHook<T>(EventHookCtx<T> ctx)
    : EventHook<T>(ctx);

internal class OnProcessedEventHook<T>(EventHookCtx<T> ctx)
    : EventHook<T>(ctx);