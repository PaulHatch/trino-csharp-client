using System;

using Microsoft.Extensions.Logging;
using MsLoggerExtensions = Microsoft.Extensions.Logging.LoggerExtensions;

namespace Trino.Core.Logging;

public static class LoggerExtensions
{
    /// <summary>Formats and writes a debug log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="eventId">The event id associated with the log.</param>
    /// <param name="exception">The exception to log.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogDebug(
        this ILoggerWrapper logger,
        EventId eventId,
        Exception exception,
        string message,
        params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Debug, eventId, exception, message, args);
    }

    /// <summary>Formats and writes a debug log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="eventId">The event id associated with the log.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogDebug(
        this ILoggerWrapper logger,
        EventId eventId,
        string message,
        params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Debug, eventId, message, args);
    }

    /// <summary>Formats and writes a debug log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogDebug(this ILoggerWrapper logger, string message, params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Debug, message, args);
    }

    /// <summary>Formats and writes a trace log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="eventId">The event id associated with the log.</param>
    /// <param name="exception">The exception to log.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogTrace(
        this ILoggerWrapper logger,
        EventId eventId,
        Exception exception,
        string message,
        params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Trace, eventId, exception, message, args);
    }

    /// <summary>Formats and writes a trace log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="eventId">The event id associated with the log.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogTrace(
        this ILoggerWrapper logger,
        EventId eventId,
        string message,
        params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Trace, eventId, message, args);
    }

    /// <summary>Formats and writes a trace log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogTrace(this ILoggerWrapper logger, string message, params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Trace, message, args);
    }

    /// <summary>Formats and writes an informational log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="eventId">The event id associated with the log.</param>
    /// <param name="exception">The exception to log.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogInformation(
        this ILoggerWrapper logger,
        EventId eventId,
        Exception exception,
        string message,
        params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Information, eventId, exception, message, args);
    }

    /// <summary>Formats and writes an informational log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="eventId">The event id associated with the log.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogInformation(
        this ILoggerWrapper logger,
        EventId eventId,
        string message,
        params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Information, eventId, message, args);
    }

    /// <summary>Formats and writes an informational log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogInformation(this ILoggerWrapper logger, string message, params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Information, message, args);
    }

    /// <summary>Formats and writes a warning log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="eventId">The event id associated with the log.</param>
    /// <param name="exception">The exception to log.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogWarning(
        this ILoggerWrapper logger,
        EventId eventId,
        Exception exception,
        string message,
        params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Warning, eventId, exception, message, args);
    }

    /// <summary>Formats and writes a warning log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="eventId">The event id associated with the log.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogWarning(
        this ILoggerWrapper logger,
        EventId eventId,
        string message,
        params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Warning, eventId, message, args);
    }

    /// <summary>Formats and writes a warning log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogWarning(this ILoggerWrapper logger, string message, params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Warning, message, args);
    }

    /// <summary>Formats and writes an error log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="eventId">The event id associated with the log.</param>
    /// <param name="exception">The exception to log.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogError(
        this ILoggerWrapper logger,
        EventId eventId,
        Exception exception,
        string message,
        params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Error, eventId, exception, message, args);
    }

    /// <summary>Formats and writes an error log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="eventId">The event id associated with the log.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogError(
        this ILoggerWrapper logger,
        EventId eventId,
        string message,
        params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Error, eventId, message, args);
    }

    /// <summary>Formats and writes an error log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogError(this ILoggerWrapper logger, string message, params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Error, message, args);
    }

    /// <summary>Formats and writes a critical log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="eventId">The event id associated with the log.</param>
    /// <param name="exception">The exception to log.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogCritical(
        this ILoggerWrapper logger,
        EventId eventId,
        Exception exception,
        string message,
        params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Critical, eventId, exception, message, args);
    }

    /// <summary>Formats and writes a critical log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="eventId">The event id associated with the log.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogCritical(
        this ILoggerWrapper logger,
        EventId eventId,
        string message,
        params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Critical, eventId, message, args);
    }

    /// <summary>Formats and writes a critical log message.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to write to.</param>
    /// <param name="message">Format string of the log message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    public static void LogCritical(this ILoggerWrapper logger, string message, params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        MsLoggerExtensions.Log(logger, LogLevel.Critical, message, args);
    }

    /// <summary>Formats the message and creates a scope.</summary>
    /// <param name="logger">The <see cref="ILoggerWrapper" /> to create the scope in.</param>
    /// <param name="messageFormat">Format string of the scope message.</param>
    /// <param name="args">An object array that contains zero or more objects to format.</param>
    /// <returns>A disposable scope object. Can be null.</returns>
    public static IDisposable? BeginScope(
        this ILoggerWrapper logger,
        string messageFormat,
        params object?[] args)
    {
        if (logger == null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        return MsLoggerExtensions.BeginScope(logger, messageFormat, args);
    }
}