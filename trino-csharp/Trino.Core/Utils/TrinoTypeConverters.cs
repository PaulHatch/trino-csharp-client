using System;
using System.Text.Json;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using Trino.Core.Model.StatementV1;
using Trino.Core.Types;

namespace Trino.Core.Utils;

/// <summary>
/// Contains all type converters for Trino types.
/// </summary>
public class TrinoTypeConverters
{
    public const string TRINO_BIGINT = "bigint";
    public const string TRINO_INTEGER = "integer";
    public const string TRINO_SMALLINT = "smallint";
    public const string TRINO_TINYINT = "tinyint";
    public const string TRINO_BOOLEAN = "boolean";
    public const string TRINO_DOUBLE = "double";
    public const string TRINO_REAL = "real";
    public const string TRINO_DECIMAL = "decimal";
    public const string TRINO_TIMESTAMP = "timestamp";
    public const string TRINO_DATE = "date";
    public const string TRINO_TIME = "time";
    public const string TRINO_WITH_TIME_ZONE_SUFFIX = "with time zone";
    public const string TRINO_TIME_WITH_TIME_ZONE = "time " + TRINO_WITH_TIME_ZONE_SUFFIX;
    public const string TRINO_TIMESTAMP_WITH_TIME_ZONE = "timestamp " + TRINO_WITH_TIME_ZONE_SUFFIX;
    public const string TRINO_VARCHAR = "varchar";
    public const string TRINO_CHAR = "char";
    public const string TRINO_UUID = "uuid";
    public const string TRINO_VARBINARY = "varbinary";
    public const string TRINO_ARRAY = "array";
    public const string TRINO_MAP = "map";
    public const string TRINO_INTERVAL_YEAR_TO_MONTH = "interval year to month";
    public const string TRINO_INTERVAL_DAY_TO_SECOND = "interval day to second";
    public const string TRINO_ROW = "row";
    public const string TRINO_JSON = "json";
    public const string TRINO_IP = "ipaddress";

    private static readonly string _trinoDateFormat = "yyyy-MM-dd";
        
    // DateTime formatter is not used: "yyyy-MM-dd HH\\:mm\\:ss.ffffff";
    // Instead a regex is used to parse the timestamp to allow extraction of the timezone.
    // "K" is the offset only.
    private static readonly Regex _trinoTimestampWithTimezoneFormat = new Regex(@"([\d]{4})-([\d]{2})-([\d]{2}) ([\d]{2})\:([\d]{2})\:([\d]{2})(\.([\d]+))? ([+-]\d\d:\d\d|UTC)");
    private static readonly Regex _trinoOffset = new Regex(@"([+-]\d\d):(\d\d)");

    private static readonly string _trinoTimeFormat = "hh\\:mm\\:ss\\.fff";

    internal static object? ConvertToTrinoTypeFromJson(object? value, string? trinoType, string? validType = null)
    {
        if (value == null)
        {
            return null;
        }

        GetNestedTypes(trinoType, out var baseType, out var typeParameters);

        if (!string.IsNullOrEmpty(validType) && validType != baseType)
        {
            throw new ArgumentException($"Column is type {trinoType} but a value of type {validType} was expected");
        }

        return ConvertToTrinoTypeFromJson(value, trinoType, baseType, typeParameters);
    }

    internal static object? ConvertToTrinoTypeFromJson(object? value, string? trinoType, string[] validTypes)
    {
        if (value == null)
        {
            return null;
        }

        GetNestedTypes(trinoType, out var baseType, out var typeParameters);

        if (!validTypes.Contains(baseType))
        {
            throw new ArgumentException($"Column is type {trinoType} but a value of type {string.Join(", ", validTypes)} was expected");
        }

        return ConvertToTrinoTypeFromJson(value, trinoType, baseType, typeParameters);
    }

    private static object? ConvertToTrinoTypeFromJson(object value, string? trinoType, string baseType, string? typeParameters)
    {
        switch (baseType.ToLowerInvariant())
        {
            case TRINO_BIGINT:
                // JSON parser automatically converts to long
                return value;
            case TRINO_INTEGER:
                return Convert.ToInt32(value, CultureInfo.InvariantCulture);
            case TRINO_SMALLINT:
                return Convert.ToInt16(value, CultureInfo.InvariantCulture);
            case TRINO_TINYINT:
                return Convert.ToSByte(value, CultureInfo.InvariantCulture);
            case TRINO_BOOLEAN:
                // JSON parser automatically converts to bool
                return value;
            case TRINO_DOUBLE:
                // NaN and infinity have no JSON number form, so the server sends them as strings.
                return value is string doubleText
                    ? double.Parse(doubleText, NumberStyles.Float, CultureInfo.InvariantCulture)
                    : value;
            case TRINO_REAL:
                return value is string realText
                    ? float.Parse(realText, NumberStyles.Float, CultureInfo.InvariantCulture)
                    : Convert.ToSingle(value, CultureInfo.InvariantCulture);
            case TRINO_DATE:
                return DateTime.ParseExact(value.ToString()!, _trinoDateFormat, CultureInfo.InvariantCulture, DateTimeStyles.None);
            case TRINO_DECIMAL:
                return new TrinoBigDecimal(value.ToString()!);
            case TRINO_CHAR:
                var str = value.ToString()!;
                if (str.Length > 0)
                {
                    return str.ToCharArray();
                }
                return null;
            case TRINO_VARCHAR:
                return value.ToString();
            case TRINO_TIME:
                return TimeSpan.ParseExact(value.ToString()!, _trinoTimeFormat, CultureInfo.InvariantCulture);
            case TRINO_TIME_WITH_TIME_ZONE:
                // No time with time zone in C#
                return value.ToString();
            case TRINO_TIMESTAMP:
                return DateTime.Parse(value.ToString()!, CultureInfo.InvariantCulture);
            case TRINO_TIMESTAMP_WITH_TIME_ZONE:
                // custom parsing to handle fractional seconds
                var timestampParts = _trinoTimestampWithTimezoneFormat.Match(value.ToString()!);
                if (!timestampParts.Success)
                {
                    throw new TrinoException($"Could not parse timestamp with time zone: {value}");
                }

                var year = int.Parse(timestampParts.Groups[1].Value, CultureInfo.InvariantCulture);
                var month = int.Parse(timestampParts.Groups[2].Value, CultureInfo.InvariantCulture);
                var day = int.Parse(timestampParts.Groups[3].Value, CultureInfo.InvariantCulture);
                var hour = int.Parse(timestampParts.Groups[4].Value, CultureInfo.InvariantCulture);
                var minute = int.Parse(timestampParts.Groups[5].Value, CultureInfo.InvariantCulture);
                var second = int.Parse(timestampParts.Groups[6].Value, CultureInfo.InvariantCulture);
                var fraction = string.IsNullOrEmpty(timestampParts.Groups[8].Value) ? 0 : int.Parse(timestampParts.Groups[8].Value, CultureInfo.InvariantCulture);
                // convert fraction to ticks, a tick is 100 nanoseconds
                // Which is 7 digits of precision
                if (timestampParts.Groups[8].Value.Length > 7)
                {
                    throw new TrinoException($"Timestamp with time zone has more than 7 digits of precision: {value}");
                }
                var fractionLength = timestampParts.Groups[8].Value.Length;
                var fractionTicks = fraction * (int)Math.Pow(10, 7 - fractionLength);
                var timezone = timestampParts.Groups[9].Value;
                var offset = TimeSpan.Zero;
                if (timezone != "UTC")
                {
                    var offsetMatch = _trinoOffset.Match(timezone);
                    // if not an offset match
                    if (!offsetMatch.Success)
                    {
                        throw new TrinoException($"Could not parse timezone in timestamp: {value}");
                    }
                    // The sign applies to the minutes as well as the hours, and is lost from "-00" once parsed.
                    var offsetHours = Math.Abs(int.Parse(offsetMatch.Groups[1].Value, CultureInfo.InvariantCulture));
                    var offsetMinutes = int.Parse(offsetMatch.Groups[2].Value, CultureInfo.InvariantCulture);
                    offset = new TimeSpan(offsetHours, offsetMinutes, 0);
                    if (timezone[0] == '-')
                    {
                        offset = offset.Negate();
                    }
                }

                var dateTimeParsed = new DateTimeOffset(year, month, day, hour, minute, second, offset).AddTicks(fractionTicks);
                return dateTimeParsed;
            case TRINO_INTERVAL_YEAR_TO_MONTH:
                var intervalYm = value.ToString()!;
                var isNegative = intervalYm.StartsWith("-", StringComparison.Ordinal);
                var yearMonth = isNegative ? intervalYm.Substring(1) : intervalYm;
                var separator = yearMonth.IndexOf('-');
                var years = int.Parse(yearMonth.Substring(0, separator), CultureInfo.InvariantCulture);
                var months = int.Parse(yearMonth.Substring(separator + 1), CultureInfo.InvariantCulture);
                return isNegative
                    ? new TrinoIntervalYearToMonth(-years, -months)
                    : new TrinoIntervalYearToMonth(years, months);
            case TRINO_INTERVAL_DAY_TO_SECOND:
                var intervalDs = value.ToString()!;
                var dayToTimeSeparator = intervalDs.IndexOf(' ');
                // The leading sign applies to the whole interval, and is lost from "-0" once parsed.
                var days = Math.Abs(int.Parse(intervalDs.Substring(0, dayToTimeSeparator), CultureInfo.InvariantCulture));
                var time = intervalDs.Substring(dayToTimeSeparator + 1);
                var interval = TimeSpan.ParseExact(time, _trinoTimeFormat, CultureInfo.InvariantCulture).Add(TimeSpan.FromDays(days));
                return intervalDs[0] == '-' ? interval.Negate() : interval;
            case TRINO_VARBINARY:
                // convert base 64 string to byte array
                return Convert.FromBase64String(value.ToString()!);
            case TRINO_ARRAY:
                return HandleComplexType(baseType, typeParameters, value);
            case TRINO_MAP:
                return HandleComplexType(baseType, typeParameters, value);
            case TRINO_UUID:
                return Guid.Parse(value.ToString()!);
            default:
                return value.ToString();
        }
    }

    public static void GetNestedTypes(string? trinoType, out string baseType, out string? typeParameters)
    {
        if (trinoType is not { Length: > 0 })
        {
            baseType = string.Empty;
            typeParameters = null;
            return;
        }

        var typeParametersIndex = trinoType.IndexOf('(');
        var typeParametersIndexEnd = trinoType.LastIndexOf(')');
        baseType = typeParametersIndex != -1 && typeParametersIndexEnd != -1
            ? trinoType.Substring(0, typeParametersIndex) + trinoType.Substring(typeParametersIndexEnd + 1, trinoType.Length - typeParametersIndexEnd - 1)
            : trinoType;
        typeParameters = typeParametersIndex != -1 ? trinoType.Substring(typeParametersIndex + 1, typeParametersIndexEnd - typeParametersIndex - 1) : null;
    }

    public static Type GetClrTypeFromTrinoType(TrinoColumn trinoType)
    {
        GetNestedTypes(trinoType.Type, out var baseType, out var typeParameters);

        switch (baseType.ToLowerInvariant())
        {
            case TRINO_BIGINT:
                return typeof(long);
            case TRINO_INTEGER:
                return typeof(int);
            case TRINO_SMALLINT:
                return typeof(short);
            case TRINO_TINYINT:
                return typeof(byte);
            case TRINO_BOOLEAN:
                return typeof(bool);
            case TRINO_DOUBLE:
                return typeof(double);
            case TRINO_REAL:
                return typeof(float);
            case TRINO_DECIMAL:
                return typeof(decimal);
            case TRINO_VARCHAR:
            case TRINO_CHAR:
                return typeof(string);
            case TRINO_TIME_WITH_TIME_ZONE:
                // No time with time zone in C#
                return typeof(string);
            case TRINO_TIMESTAMP_WITH_TIME_ZONE:
                return typeof(DateTimeOffset);
            case TRINO_TIMESTAMP:
            case TRINO_DATE:
                return typeof(DateTime);
            case TRINO_INTERVAL_YEAR_TO_MONTH:
                return typeof(TrinoIntervalYearToMonth);
            case TRINO_TIME:
            case TRINO_INTERVAL_DAY_TO_SECOND:
                return typeof(TimeSpan);
            case TRINO_VARBINARY:
                // convert base 64 string to byte array
                return typeof(byte[]);
            case TRINO_ARRAY:
                return typeof(List<object>);
            case TRINO_MAP:
                return typeof(Dictionary<object, object>);
            case TRINO_UUID:
                return typeof(Guid);
            default:
                return typeof(string);
        }
    }

    public static Type GetTrinoTypeFromClrType(Type t)
    {
        switch (t.Name)
        {
            case TRINO_BIGINT:
                return typeof(long);
            case TRINO_INTEGER:
                return typeof(int);
            case TRINO_SMALLINT:
                return typeof(short);
            case TRINO_TINYINT:
                return typeof(byte);
            case TRINO_BOOLEAN:
                return typeof(bool);
            case TRINO_DOUBLE:
                return typeof(double);
            case TRINO_REAL:
                return typeof(float);
            case TRINO_DECIMAL:
                return typeof(decimal);
            case TRINO_VARCHAR:
            case TRINO_CHAR:
                return typeof(string);
            case TRINO_TIME_WITH_TIME_ZONE:
                // No time with time zone in C#
                return typeof(string);
            case TRINO_TIMESTAMP_WITH_TIME_ZONE:
                return typeof(DateTimeOffset);
            case TRINO_TIMESTAMP:
            case TRINO_DATE:
            case TRINO_INTERVAL_YEAR_TO_MONTH:
                return typeof(DateTime);
            case TRINO_TIME:
            case TRINO_INTERVAL_DAY_TO_SECOND:
                return typeof(TimeSpan);
            case TRINO_VARBINARY:
                // convert base 64 string to byte array
                return typeof(byte[]);
            case TRINO_ARRAY:
                return typeof(List<object>);
            case TRINO_MAP:
                return typeof(Dictionary<object, object>);
            case TRINO_UUID:
                return typeof(Guid);
            default:
                return typeof(string);
        }
    }

    private static object HandleComplexType(string baseType, string? typeParameters, object value)
    {
        if (baseType == TRINO_ARRAY)
        {
            if (typeParameters == null)
            {
                throw new TrinoException("Array type must have type parameters");
            }

            JsonElement arrayElement;
            if (value is string stringValue)
            {
                try
                {
                    using var doc = JsonDocument.Parse(stringValue);
                    arrayElement = doc.RootElement.Clone();
                }
                catch (Exception ex)
                {
                    throw new TrinoException("Failed to parse string as JSON array", ex);
                }
            }
            else if (value is JsonElement {ValueKind: JsonValueKind.Array} je)
            {
                arrayElement = je;
            }
            else
            {
                throw new TrinoException("Array type expected to be JsonElement with Array kind");
            }

            var list = new List<object?>();
            foreach (var item in arrayElement.EnumerateArray())
            {
                list.Add(ConvertToTrinoTypeFromJson(GetJsonElementValue(item), typeParameters));
            }

            return list;
        }
        else if (baseType == TRINO_MAP)
        {
            if (typeParameters == null)
            {
                throw new TrinoException("Map type must have type parameters");
            }

            JsonElement objectElement;
            if (value is string stringValue)
            {
                try
                {
                    using var doc = JsonDocument.Parse(stringValue);
                    objectElement = doc.RootElement.Clone();
                }
                catch (Exception ex)
                {
                    throw new TrinoException("Failed to parse string as JSON object", ex);
                }
            }
            else if (value is JsonElement {ValueKind: JsonValueKind.Object} je)
            {
                objectElement = je;
            }
            else
            {
                throw new TrinoException("Map type expected to be JsonElement with Object kind");
            }

            var map = new Dictionary<object, object?>();
            var types = typeParameters.Split(',');
            var keyType = types[0].Trim();
            var valueType = types[1].Trim();
            foreach (var item in objectElement.EnumerateObject())
            {
                var key = ConvertToTrinoTypeFromJson(item.Name, keyType)
                    ?? throw new TrinoException("Map key cannot be null");
                map.Add(key, ConvertToTrinoTypeFromJson(GetJsonElementValue(item.Value), valueType));
            }

            return map;
        }
        else
        {
            throw new Exception("Unknown complex type");
        }
    }

    private static object? GetJsonElementValue(JsonElement element)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.String:
                return element.GetString();
            case JsonValueKind.Number:
                if (element.TryGetInt64(out var longVal))
                {
                    return longVal;
                }

                return element.GetDouble();
            case JsonValueKind.True:
                return true;
            case JsonValueKind.False:
                return false;
            case JsonValueKind.Null:
                return null;
            case JsonValueKind.Array:
            case JsonValueKind.Object:
                return element;
            default:
                return element.ToString();
        }
    }
}