using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

namespace Trino.Core.Utils;

public class TrinoFunction
{
    private readonly string catalog;
    private readonly string functionName;
    private readonly IList<object> parameters;

    public TrinoFunction(string catalog, string functionName, IList<object> parameters)
    {
        this.catalog = catalog;
        this.functionName = functionName;
        this.parameters = parameters;
    }

    public virtual Task<RecordExecutor> ExecuteAsync(ClientSession session)
    {
        var statement = BuildFunctionStatement();
        return RecordExecutor.Execute(session, statement);
    }

    protected virtual string BuildFunctionStatement()
    {
        var name = string.IsNullOrEmpty(catalog) ? functionName : $"{catalog}.{functionName}";
        var arguments = parameters.Select(parameter => new QueryParameter(parameter).SqlExpressionValue);

        return $"{name}({string.Join(", ", arguments)})";
    }
}