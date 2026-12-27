using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Numerics;
using Trino.Core.Types;

namespace Trino.Core;

/// <summary>
/// A query parameter for a Trino query.
/// </summary>
public class QueryParameter
{
    public QueryParameter(object? value)
    {
        Value = value;
    }

    /// <summary>
    /// The value of the parameter.
    /// </summary>
    public object? Value { get; set; }

    /// <summary>
    /// Get the string representation of the parameter value that can be used in a SQL expression.
    /// </summary>
    internal string SqlExpressionValue
    {
        get
        {
            switch (Value)
            {
                case null:
                case DBNull:
                    return "NULL";
                case string s:
                    return Quote(s);
                case DateTime dateTime:
                    return $"timestamp '{dateTime.ToString("yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture)}'";
                case DateTimeOffset offset:
                    return $"\"timestamp with time zone\" '{offset.ToString("yyyy-MM-dd HH:mm:ss.fff zzz", CultureInfo.InvariantCulture)}'";
                case TimeSpan span:
                    return $"'{span:c}'";
                case Guid guid:
                    return $"'{guid}'";
                case bool b:
                    return b ? "TRUE" : "FALSE";
                case byte[] binary:
                    return $"X'{BitConverter.ToString(binary).Replace("-", "")}'";
                case IEnumerable<object> enumerable:
                {
                    var items = enumerable
                        .Select(item => new QueryParameter(item).SqlExpressionValue);
                    return $"({string.Join(", ", items)})";
                }
                // "R" keeps the full value on .NET Framework, where the default format rounds to fewer digits.
                case double d:
                    return NonFiniteExpression(d) ?? d.ToString("R", CultureInfo.InvariantCulture);
                case float f:
                    return NonFiniteExpression(f) is { } nonFinite
                        ? $"CAST({nonFinite} AS real)"
                        : f.ToString("R", CultureInfo.InvariantCulture);
                case sbyte or byte or short or ushort or int or uint or long or ulong or nint or nuint or decimal
                    or BigInteger:
                    return ((IFormattable)Value).ToString(null, CultureInfo.InvariantCulture);
                case TrinoBigDecimal bigDecimal:
                    return bigDecimal.ToString();
                case TrinoIntervalYearToMonth interval:
                    return $"INTERVAL '{interval}' YEAR TO MONTH";
                // Anything not known to be safe as a bare expression is sent as a string, so a value can never be
                // read as SQL.
                case IFormattable formattable:
                    return Quote(formattable.ToString(null, CultureInfo.InvariantCulture));
                default:
                    return Quote(Value.ToString() ?? string.Empty);
            }
        }
    }

    private static string Quote(string value) => $"'{value.Replace("'", "''")}'";

    // Trino has no literal syntax for these values, only functions that return them as double.
    private static string? NonFiniteExpression(double value)
    {
        if (double.IsNaN(value))
        {
            return "nan()";
        }

        if (double.IsPositiveInfinity(value))
        {
            return "infinity()";
        }

        return double.IsNegativeInfinity(value) ? "-infinity()" : null;
    }
}