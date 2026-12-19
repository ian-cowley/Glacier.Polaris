using System;
using System.Linq.Expressions;

namespace Glacier.Polaris
{
    public sealed class Expr
    {
        public System.Linq.Expressions.Expression Expression { get; }

        internal Expr(System.Linq.Expressions.Expression expression)
        {
            Expression = expression;
        }

        public static Expr Col(string name)
        {
            return new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.FunctionsCol, System.Linq.Expressions.Expression.Constant(name)));
        }

        // Arithmetic Operators (Expr)
        public static Expr operator +(Expr left, Expr right) => BuildBinary(left, right, System.Linq.Expressions.ExpressionType.Add);
        public static Expr operator -(Expr left, Expr right) => BuildBinary(left, right, System.Linq.Expressions.ExpressionType.Subtract);
        public static Expr operator *(Expr left, Expr right) => BuildBinary(left, right, System.Linq.Expressions.ExpressionType.Multiply);
        public static Expr operator /(Expr left, Expr right) => BuildBinary(left, right, System.Linq.Expressions.ExpressionType.Divide);

        // Arithmetic Operators (Int32 Literal)
        public static Expr operator +(Expr left, int right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.Add);
        public static Expr operator -(Expr left, int right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.Subtract);
        public static Expr operator *(Expr left, int right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.Multiply);
        public static Expr operator /(Expr left, int right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.Divide);

        // Arithmetic Operators (Double Literal)
        public static Expr operator +(Expr left, double right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.Add);
        public static Expr operator -(Expr left, double right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.Subtract);
        public static Expr operator *(Expr left, double right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.Multiply);
        public static Expr operator /(Expr left, double right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.Divide);

        // Boolean Operators
        public static Expr operator &(Expr left, Expr right) => BuildBinary(left, right, System.Linq.Expressions.ExpressionType.And);
        public static Expr operator |(Expr left, Expr right) => BuildBinary(left, right, System.Linq.Expressions.ExpressionType.Or);
        public static bool operator true(Expr e) => throw new InvalidOperationException("Expr used in conditional context; use & instead of &&.");
        public static bool operator false(Expr e) => throw new InvalidOperationException("Expr used in conditional context; use & instead of &&.");

        // Comparison Operators
        public static Expr operator >(Expr left, Expr right) => BuildBinary(left, right, System.Linq.Expressions.ExpressionType.GreaterThan);

        public static Expr operator <(Expr left, Expr right) => BuildBinary(left, right, System.Linq.Expressions.ExpressionType.LessThan);
        public static Expr operator >=(Expr left, Expr right) => BuildBinary(left, right, System.Linq.Expressions.ExpressionType.GreaterThanOrEqual);
        public static Expr operator %(Expr left, Expr right) => BuildBinary(left, right, System.Linq.Expressions.ExpressionType.Modulo);
        public static Expr operator <=(Expr left, Expr right) => BuildBinary(left, right, System.Linq.Expressions.ExpressionType.LessThanOrEqual);
        public static Expr operator ==(Expr left, Expr right) => BuildBinary(left, right, System.Linq.Expressions.ExpressionType.Equal);
        public static Expr operator !=(Expr left, Expr right) => BuildBinary(left, right, System.Linq.Expressions.ExpressionType.NotEqual);

        // Literal conversions for comparisons (Int32)
        public static Expr operator >(Expr left, int right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.GreaterThan);
        public static Expr operator <(Expr left, int right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.LessThan);
        public static Expr operator >=(Expr left, int right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.GreaterThanOrEqual);
        public static Expr operator <=(Expr left, int right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.LessThanOrEqual);
        public static Expr operator ==(Expr left, int right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.Equal);
        public static Expr operator !=(Expr left, int right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.NotEqual);

        // Literal conversions for comparisons (Double)
        public static Expr operator >(Expr left, double right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.GreaterThan);
        public static Expr operator <(Expr left, double right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.LessThan);
        public static Expr operator >=(Expr left, double right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.GreaterThanOrEqual);
        public static Expr operator <=(Expr left, double right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.LessThanOrEqual);
        public static Expr operator ==(Expr left, double right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.Equal);
        public static Expr operator !=(Expr left, double right) => BuildBinary(left, new Expr(System.Linq.Expressions.Expression.Constant(right)), System.Linq.Expressions.ExpressionType.NotEqual);

        private static Expr BuildBinary(Expr left, Expr right, System.Linq.Expressions.ExpressionType type)
        {
            var binary = System.Linq.Expressions.Expression.MakeBinary(type, left.Expression, right.Expression);
            return new Expr(binary);
        }

        public static Expr Lit(object value)
        {
            var method = ExprOpMethods.LitOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, System.Linq.Expressions.Expression.Constant(value, typeof(object))));
        }

        public static WhenExpr When(Expr condition) => new WhenExpr(condition);

        public Expr Sum() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.SumOp, this.Expression));
        public Expr Mean() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.MeanOp, this.Expression));
        public Expr Min() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.MinOp, this.Expression));
        public Expr Max() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.MaxOp, this.Expression));
        public Expr Std() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.StdOp, this.Expression));
        public Expr Var() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.VarOp, this.Expression));
        public Expr Median() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.MedianOp, this.Expression));
        public Expr Count() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.CountOp, this.Expression));
        public Expr NUnique() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.NUniqueOp, this.Expression));
        public Expr Quantile(double quantile) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.QuantileOp, this.Expression, System.Linq.Expressions.Expression.Constant(quantile)));
        public Expr RollingMean(int window) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.RollingMeanOp, this.Expression, System.Linq.Expressions.Expression.Constant(window)));
        public Expr RollingSum(int window) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.RollingSumOp, this.Expression, System.Linq.Expressions.Expression.Constant(window)));
        public Expr RollingMin(int window) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.RollingMinOp, this.Expression, System.Linq.Expressions.Expression.Constant(window)));
        public Expr RollingMax(int window) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.RollingMaxOp, this.Expression, System.Linq.Expressions.Expression.Constant(window)));
        public Expr RollingStd(int window) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.RollingStdOp, this.Expression, System.Linq.Expressions.Expression.Constant(window)));

        public Expr EWMMean(double alpha) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.EWMMeanOp, this.Expression, System.Linq.Expressions.Expression.Constant(alpha)));

        public Expr ExpandingMean() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.ExpandingMeanOp, this.Expression));
        public Expr ExpandingSum() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.ExpandingSumOp, this.Expression));
        public Expr ExpandingMin() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.ExpandingMinOp, this.Expression));
        public Expr ExpandingMax() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.ExpandingMaxOp, this.Expression));
        public Expr ExpandingStd() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.ExpandingStdOp, this.Expression));
        public Expr CumSum() => ExpandingSum();
        public Expr CumMean() => ExpandingMean();
        public Expr CumMin() => ExpandingMin();
        public Expr CumMax() => ExpandingMax();
        public Expr ExpandingProd(bool reverse = false) => CumProd(reverse);
        public Expr ExpandingCount(bool reverse = false) => CumCount(reverse);
        public ListNamespace List() => new ListNamespace(this);
        public StructNamespace Struct() => new StructNamespace(this);

        public Expr Unique() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.UniqueOp, this.Expression));
        public Expr Duration() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.DurationOp, this.Expression));
        public Expr Contains(object value) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.ContainsOp, this.Expression, System.Linq.Expressions.Expression.Constant(value)));
        public Expr Join(string separator) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.JoinStringOp, this.Expression, System.Linq.Expressions.Expression.Constant(separator)));

        public Expr TotalDays() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.TotalDaysOp, this.Expression));
        public Expr TotalHours() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.TotalHoursOp, this.Expression));
        public Expr TotalSeconds() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.TotalSecondsOp, this.Expression));

        public Expr Shift(int n) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.ShiftOp, this.Expression, System.Linq.Expressions.Expression.Constant(n)));

        public Expr Diff(int n) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.DiffOp, this.Expression, System.Linq.Expressions.Expression.Constant(n)));

        public Expr Abs() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.AbsOp, this.Expression));

        public Expr Clip(double min, double max) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.ClipOp, this.Expression, System.Linq.Expressions.Expression.Constant(min), System.Linq.Expressions.Expression.Constant(max)));

        public Expr DropNulls() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.DropNullsOp, this.Expression));

        public Expr Over(params string[] columns)
        {
            return new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.OverOp, this.Expression, System.Linq.Expressions.Expression.Constant(columns)));
        }


        public Expr FillNull(FillStrategy strategy)
        {
            var method = ExprOpMethods.FillNullOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, this.Expression, System.Linq.Expressions.Expression.Constant(strategy)));
        }


        public Expr FillNull(object value)
        {
            var method = ExprOpMethods.FillNullLiteralOp;
            // Must box value types to object via Expression.Convert to match the method's object parameter
            System.Linq.Expressions.Expression valueExpr = System.Linq.Expressions.Expression.Constant(value);
            if (value != null && value.GetType().IsValueType)
                valueExpr = System.Linq.Expressions.Expression.Convert(valueExpr, typeof(object));
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, this.Expression, valueExpr));
        }

        internal static Expr FillNullExprOp(Expr e, Expr value) => null!;

        public Expr FillNull(Expr value)
        {
            var method = ExprOpMethods.FillNullExprOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, this.Expression, value.Expression));
        }

        public static Expr operator -(Expr e) => new Expr(System.Linq.Expressions.Expression.Negate(e.Expression));
        public StringNamespace Str() => new StringNamespace(this);
        public BinaryNamespace Bin() => new BinaryNamespace(this);
        public TemporalNamespace Dt() => new TemporalNamespace(this);

        public Expr Alias(string name)
        {
            return new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.AliasOp, this.Expression, System.Linq.Expressions.Expression.Constant(name)));
        }

        public Expr IsNull()
        {
            return new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.IsNullOp, this.Expression));
        }

        public Expr IsNotNull()
        {
            return new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.IsNotNullOp, this.Expression));
        }

        public Expr Cast(Type targetType)
        {
            return new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.CastOp, this.Expression, System.Linq.Expressions.Expression.Constant(targetType)));
        }

        public static Expr RegexMatch(string name, string pattern)
        {
            return new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.RegexMatchOp, System.Linq.Expressions.Expression.Constant(name), System.Linq.Expressions.Expression.Constant(pattern)));
        }

        internal static Expr SumOp(Expr e) => null!;
        internal static Expr MeanOp(Expr e) => null!;
        internal static Expr MinOp(Expr e) => null!;
        internal static Expr MaxOp(Expr e) => null!;
        internal static Expr StdOp(Expr e) => null!;
        internal static Expr VarOp(Expr e) => null!;
        internal static Expr MedianOp(Expr e) => null!;
        internal static Expr CountOp(Expr e) => null!;
        internal static Expr NUniqueOp(Expr e) => null!;
        internal static Expr QuantileOp(Expr e, double quantile) => null!;
        internal static Expr OverOp(Expr e, string[] columns) => null!;
        internal static Expr RollingMeanOp(Expr e, int window) => null!;
        internal static Expr RollingSumOp(Expr e, int window) => null!;
        public Expr EWMStd(double alpha) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.EWMStdOp, this.Expression, System.Linq.Expressions.Expression.Constant(alpha)));
        public Expr First() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.FirstOp, this.Expression));
        public Expr Last() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.LastOp, this.Expression));
        public Expr IsDuplicated() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.IsDuplicatedOp, this.Expression));
        public Expr IsUnique() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.IsUniqueOp, this.Expression));
        public Expr All() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.AllOp, this.Expression));
        public Expr Any() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.AnyOp, this.Expression));

        public Expr IsIn(params object[] values)
        {
            return new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.IsInOp, this.Expression, System.Linq.Expressions.Expression.Constant(values, typeof(object[]))));
        }

        public Expr IsIn(System.Collections.IEnumerable values)
        {
            var list = new System.Collections.Generic.List<object?>();
            foreach (var v in values) list.Add(v);
            return new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.IsInOp, this.Expression, System.Linq.Expressions.Expression.Constant(list.ToArray(), typeof(object[]))));
        }

        public Expr IsIn(Expr other)
        {
            return new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.IsInExprOp, this.Expression, other.Expression));
        }

        public Expr IsBetween(object lower, object upper, string closed = "both")
        {
            return new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.IsBetweenOp, this.Expression, System.Linq.Expressions.Expression.Constant(lower, typeof(object)), System.Linq.Expressions.Expression.Constant(upper, typeof(object)), System.Linq.Expressions.Expression.Constant(closed)));
        }

        public Expr IsBetween(Expr lower, Expr upper, string closed = "both")
        {
            return new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.IsBetweenExprOp, this.Expression, lower.Expression, upper.Expression, System.Linq.Expressions.Expression.Constant(closed)));
        }

        public Expr IsNan() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.IsNanOp, this.Expression));
        public Expr IsNotNan() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.IsNotNanOp, this.Expression));
        public Expr IsFinite() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.IsFiniteOp, this.Expression));
        public Expr IsInfinite() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.IsInfiniteOp, this.Expression));

        internal static Expr AllOp(Expr e) => null!;
        internal static Expr AnyOp(Expr e) => null!;
        internal static Expr IsInOp(Expr e, object[] values) => null!;
        internal static Expr IsInExprOp(Expr e, Expr other) => null!;
        internal static Expr IsBetweenOp(Expr e, object lower, object upper, string closed) => null!;
        internal static Expr IsBetweenExprOp(Expr e, Expr lower, Expr upper, string closed) => null!;
        internal static Expr IsNanOp(Expr e) => null!;
        internal static Expr IsNotNanOp(Expr e) => null!;
        internal static Expr IsFiniteOp(Expr e) => null!;
        internal static Expr IsInfiniteOp(Expr e) => null!;
        public Expr Sign() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.SignOp, this.Expression));
        public Expr Pow(double exponent) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.PowOp, this.Expression, System.Linq.Expressions.Expression.Constant(exponent)));
        public Expr Pow(Expr exponent) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.PowExprOp, this.Expression, exponent.Expression));
        public Expr Log1p() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.Log1pOp, this.Expression));
        public Expr Cbrt() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.CbrtOp, this.Expression));
        public Expr Dot(Expr other) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.DotOp, this.Expression, other.Expression));

        public static Expr Coalesce(params Expr[] exprs)
        {
            var method = ExprOpMethods.CoalesceOp;
            var arrayExpr = System.Linq.Expressions.Expression.Constant(exprs, typeof(Expr[]));
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, arrayExpr));
        }

        internal static Expr SignOp(Expr e) => null!;
        internal static Expr PowOp(Expr e, double exponent) => null!;
        internal static Expr PowExprOp(Expr e, Expr exponent) => null!;
        internal static Expr Log1pOp(Expr e) => null!;
        internal static Expr CbrtOp(Expr e) => null!;
        internal static Expr DotOp(Expr left, Expr right) => null!;
        internal static Expr CoalesceOp(Expr[] exprs) => null!;
        internal static Expr RollingMinOp(Expr e, int window) => null!;
        internal static Expr RollingMaxOp(Expr e, int window) => null!;
        internal static Expr EWMMeanOp(Expr e, double alpha) => null!;
        internal static Expr ExpandingMeanOp(Expr e) => null!;
        internal static Expr ExpandingSumOp(Expr e) => null!;
        internal static Expr ExpandingMinOp(Expr e) => null!;
        internal static Expr ExpandingMaxOp(Expr e) => null!;
        internal static Expr ExpandingStdOp(Expr e) => null!;
        internal static Expr ListOp(Expr e) => null!;
        internal static Expr UniqueOp(Expr e) => null!;
        internal static Expr DurationOp(Expr e) => null!;
        internal static Expr Temporal_SubtractDurationOp(Expr e, Expr duration) => null!;
        internal static Expr Temporal_SubtractOp(Expr e, Expr other) => null!;
        internal static Expr AliasOp(Expr e, string name) => null!;
        internal static Expr Bin_EncodeOp(Expr e, string encoding) => null!;
        internal static Expr Bin_DecodeOp(Expr e, string encoding) => null!;
        internal static Expr ContainsOp(Expr e, object value) => null!;
        internal static Expr JoinStringOp(Expr e, string separator) => null!;
        internal static Expr TotalDaysOp(Expr e) => null!;
        internal static Expr TotalHoursOp(Expr e) => null!;
        internal static Expr TotalSecondsOp(Expr e) => null!;
        internal static Expr RollingStdOp(Expr e, int window) => null!;
        internal static Expr List_GetOp(Expr e, int index) => null!;
        internal static Expr List_SumOp(Expr e) => null!;
        internal static Expr List_MeanOp(Expr e) => null!;
        internal static Expr List_MinOp(Expr e) => null!;
        internal static Expr List_MaxOp(Expr e) => null!;
        internal static Expr List_UniqueOp(Expr e) => null!;
        internal static Expr List_ContainsOp(Expr e, object value) => null!;
        internal static Expr List_JoinOp(Expr e, string separator) => null!;
        internal static Expr List_LengthsOp(Expr e) => null!;
        internal static Expr Struct_FieldOp(Expr e, string name) => null!;
        internal static Expr Bin_StartsWithOp(Expr e, byte[] prefix) => null!;
        internal static Expr Bin_EndsWithOp(Expr e, byte[] suffix) => null!;
        internal static Expr RegexMatchOp(string name, string pattern) => null!;
        internal static Expr Str_ContainsOp(Expr e, string pattern) => null!;
        internal static Expr Str_LengthsOp(Expr e) => null!;
        internal static Expr Str_StartsWithOp(Expr e, string prefix) => null!;
        internal static Expr Str_EndsWithOp(Expr e, string suffix) => null!;
        internal static Expr Str_ToUpperOp(Expr e) => null!;
        internal static Expr Str_ToLowerOp(Expr e) => null!;
        internal static Expr WhenThenOtherwiseOp(Expr condition, Expr thenResult, Expr otherwiseResult) => null!;
        internal static Expr LitOp(object value) => null!;
        public Expr Year() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.YearOp, this.Expression));
        public Expr Month() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.MonthOp, this.Expression));
        public Expr Day() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.DayOp, this.Expression));

        internal static Expr IsNullOp(Expr e) => null!;
        internal static Expr IsNotNullOp(Expr e) => null!;
        internal static Expr YearOp(Expr e) => null!;
        internal static Expr MonthOp(Expr e) => null!;
        internal static Expr DayOp(Expr e) => null!;
        internal static Expr HourOp(Expr e) => null!;
        internal static Expr MinuteOp(Expr e) => null!;
        internal static Expr SecondOp(Expr e) => null!;
        internal static Expr NanosecondOp(Expr e) => null!;
        internal static Expr Bin_ContainsOp(Expr e, byte[] pattern) => null!;
        internal static Expr Bin_LengthsOp(Expr e) => null!;
        internal static Expr FillNullOp(Expr e, FillStrategy strategy) => null!;
        internal static Expr FillNullLiteralOp(Expr e, object value) => null!;
        internal static Expr CastOp(Expr source, Type targetType) => null!;
        internal static Expr ShiftOp(Expr e, int n) => null!;
        internal static Expr DiffOp(Expr e, int n) => null!;
        internal static Expr AbsOp(Expr e) => null!;
        internal static Expr ClipOp(Expr e, double min, double max) => null!;
        internal static Expr DropNullsOp(Expr e) => null!;

        public override bool Equals(object? obj) => ReferenceEquals(this, obj);
        public override int GetHashCode() => Expression.GetHashCode();
        internal static Expr EWMStdOp(Expr e, double alpha) => null!;
        internal static Expr FirstOp(Expr e) => null!;
        internal static Expr LastOp(Expr e) => null!;
        internal static Expr IsDuplicatedOp(Expr e) => null!;
        internal static Expr IsUniqueOp(Expr e) => null!;
        internal static Expr Str_ReplaceOp(Expr e, string oldValue, string newValue) => null!;
        internal static Expr Str_ReplaceAllOp(Expr e, string oldValue, string newValue) => null!;
        internal static Expr Str_StripOp(Expr e) => null!;
        internal static Expr Str_LStripOp(Expr e) => null!;
        internal static Expr Str_RStripOp(Expr e) => null!;
        internal static Expr Str_SplitOp(Expr e, string separator) => null!;
        internal static Expr Str_SliceOp(Expr e, int start, int? length) => null!;
        internal static Expr Str_ToDateOp(Expr e, string? format) => null!;
        internal static Expr Str_ToDatetimeOp(Expr e, string? format) => null!;
        internal static Expr WeekdayOp(Expr e) => null!;
        internal static Expr QuarterOp(Expr e) => null!;
        internal static Expr Dt_WeekdayOp(Expr e) => null!;
        internal static Expr Dt_QuarterOp(Expr e) => null!;
        internal static Expr Dt_OffsetByOp(Expr e, string duration) => null!;
        internal static Expr Dt_RoundOp(Expr e, string every) => null!;
        internal static Expr Dt_EpochOp(Expr e, string unit) => null!;
        internal static Expr SqrtOp(Expr e) => null!;
        internal static Expr LogOp(Expr e) => null!;
        internal static Expr Log10Op(Expr e) => null!;
        internal static Expr ExpOp(Expr e) => null!;
        internal static Expr SinOp(Expr e) => null!;
        internal static Expr CosOp(Expr e) => null!;
        internal static Expr TanOp(Expr e) => null!;
        internal static Expr RankOp(Expr e, bool descending) => null!;
        internal static Expr PctChangeOp(Expr e, int n) => null!; public Expr Sqrt() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.SqrtOp, this.Expression));
        public Expr Log() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.LogOp, this.Expression));
        public Expr Log10() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.Log10Op, this.Expression));
        public Expr Exp() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.ExpOp, this.Expression));
        public Expr Sin() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.SinOp, this.Expression));
        public Expr Cos() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.CosOp, this.Expression));
        public Expr Tan() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.TanOp, this.Expression));
        public Expr Rank(bool descending = false) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.RankOp, this.Expression, System.Linq.Expressions.Expression.Constant(descending)));
        public Expr PctChange(int n = 1) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.PctChangeOp, this.Expression, System.Linq.Expressions.Expression.Constant(n))); public Expr Floor() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.FloorOp, this.Expression));
        public Expr Ceil() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.CeilOp, this.Expression));
        public Expr Round(int decimals = 0) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.RoundOp, this.Expression, System.Linq.Expressions.Expression.Constant(decimals)));
        public Expr NullCount() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.NullCountOp, this.Expression)); internal static Expr FloorOp(Expr e) => null!;
        internal static Expr CeilOp(Expr e) => null!;
        internal static Expr RoundOp(Expr e, int decimals) => null!;
        internal static Expr NullCountOp(Expr e) => null!;
        internal static Expr ArgMinOp(Expr e) => null!;
        internal static Expr ArgMaxOp(Expr e) => null!; public Expr CumCount(bool reverse = false) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.CumCountOp, this.Expression, System.Linq.Expressions.Expression.Constant(reverse)));

        public Expr CumProd(bool reverse = false) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.CumProdOp, this.Expression, System.Linq.Expressions.Expression.Constant(reverse))); internal static Expr CumCountOp(Expr e, bool reverse) => null!;
        internal static Expr CumProdOp(Expr e, bool reverse) => null!;

        internal static Expr Struct_RenameFieldsOp(Expr e, string[] newNames) => null!;
        internal static Expr Struct_JsonEncodeOp(Expr e) => null!;
        internal static Expr Struct_WithFieldsOp(Expr e, Expr[] fieldExprs) => null!; internal static Expr List_SortOp(Expr e, bool descending) => null!;
        internal static Expr List_ReverseOp(Expr e) => null!;
        internal static Expr Str_HeadOp(Expr e, int n) => null!;
        internal static Expr Str_TailOp(Expr e, int n) => null!;
        internal static Expr Str_PadStartOp(Expr e, int width, char fillChar) => null!;
        internal static Expr Str_PadEndOp(Expr e, int width, char fillChar) => null!;
        internal static Expr Str_ToTitlecaseOp(Expr e) => null!;
        internal static Expr Str_ExtractOp(Expr e, string pattern) => null!;
        internal static Expr Str_ReverseOp(Expr e) => null!; internal static Expr Dt_TruncateOp(Expr e, string every) => null!;
        internal static Expr Dt_OrdinalDayOp(Expr e) => null!;
        internal static Expr Dt_TimestampOp(Expr e, string unit) => null!;
        internal static Expr Dt_WithTimeUnitOp(Expr e, string unit) => null!;
        internal static Expr Dt_CastTimeUnitOp(Expr e, string unit) => null!;
        internal static Expr Dt_MonthStartOp(Expr e) => null!;
        internal static Expr Dt_MonthEndOp(Expr e) => null!;
        internal static Expr Dt_ConvertTimeZoneOp(Expr e, string targetTimeZoneId, string sourceTimeZoneId) => null!;
        /// <summary>Represents a reference to the element within a list.eval() context. Equivalent to Python Polars' pl.element().</summary>
        public static Expr Element()
        {
            var method = ExprOpMethods.ElementOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method));
        }
        internal static Expr ElementOp() => null!; internal static Expr List_EvalOp(Expr e, Expr elementExpr) => null!;
        public Expr GatherEvery(int n, int offset = 0)
        {
            var method = ExprOpMethods.GatherEveryOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, this.Expression, System.Linq.Expressions.Expression.Constant(n), System.Linq.Expressions.Expression.Constant(offset)));
        }

        public Expr SearchSorted(Expr element)
        {
            var method = ExprOpMethods.SearchSortedOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, this.Expression, element.Expression));
        }

        public Expr Slice(int offset, int? length = null)
        {
            var method = ExprOpMethods.SliceOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, this.Expression, System.Linq.Expressions.Expression.Constant(offset), System.Linq.Expressions.Expression.Constant(length, typeof(int?))));
        }

        public Expr TopK(int k)
        {
            var method = ExprOpMethods.TopKOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, this.Expression, System.Linq.Expressions.Expression.Constant(k)));
        }

        public Expr BottomK(int k)
        {
            var method = ExprOpMethods.BottomKOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, this.Expression, System.Linq.Expressions.Expression.Constant(k)));
        }
        internal static Expr Str_ExtractAllOp(Expr e, string pattern) => null!;
        internal static Expr Str_JsonDecodeOp(Expr e) => null!;
        internal static Expr Str_JsonEncodeOp(Expr e) => null!;
        internal static Expr Str_ToViewOp(Expr e) => null!;
        internal static Expr GatherEveryOp(Expr e, int n, int offset) => null!;
        internal static Expr SearchSortedOp(Expr e, Expr element) => null!;
        internal static Expr SliceOp(Expr e, int offset, int? length) => null!;
        internal static Expr TopKOp(Expr e, int k) => null!;
        internal static Expr BottomKOp(Expr e, int k) => null!; public Expr ArgMin() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.ArgMinOp, this.Expression));
        public Expr ArgMax() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.ArgMaxOp, this.Expression));
        internal static Expr List_ArgMinOp(Expr e) => null!;
        internal static Expr List_ArgMaxOp(Expr e) => null!;
        internal static Expr List_DiffOp(Expr e, int n) => null!;
        internal static Expr List_ShiftOp(Expr e, int n) => null!;
        internal static Expr List_SliceOp(Expr e, int offset, int? length) => null!;
        public Expr ValueCounts(bool sort = false, bool parallel = true) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.ValueCountsOp, this.Expression, System.Linq.Expressions.Expression.Constant(sort), System.Linq.Expressions.Expression.Constant(parallel)));
        public Expr IsFirst() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.IsFirstOp, this.Expression));
        public Expr Entropy() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.EntropyOp, this.Expression));
        public Expr ApproxNUnique() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.ApproxNUniqueOp, this.Expression));
        public Expr Hash() => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.HashOp, this.Expression));
        internal static Expr ValueCountsOp(Expr e, bool sort, bool parallel) => null!;
        internal static Expr IsFirstOp(Expr e) => null!;
        internal static Expr EntropyOp(Expr e) => null!;
        internal static Expr ApproxNUniqueOp(Expr e) => null!;
        internal static Expr HashOp(Expr e) => null!; public Expr MapElements(Func<object?, object?> mapping, Type returnType) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.MapElementsOp, this.Expression, System.Linq.Expressions.Expression.Constant(mapping), System.Linq.Expressions.Expression.Constant(returnType)));
        public Expr Reinterpret(Type targetType) => new Expr(System.Linq.Expressions.Expression.Call(null, ExprOpMethods.ReinterpretOp, this.Expression, System.Linq.Expressions.Expression.Constant(targetType)));
        internal static Expr MapElementsOp(Expr e, Func<object?, object?> mapping, Type returnType) => null!;
        internal static Expr ReinterpretOp(Expr e, Type targetType) => null!;
    }

    public sealed class WhenExpr
    {
        private readonly Expr _condition;
        internal WhenExpr(Expr condition) => _condition = condition;

        public ThenExpr Then(Expr result) => new ThenExpr(_condition, result);
        public ThenExpr Then(object literal) => new ThenExpr(_condition, Expr.Lit(literal));
    }

    public sealed class ThenExpr
    {
        private readonly Expr _condition;
        private readonly Expr _thenResult;
        internal ThenExpr(Expr condition, Expr result)
        {
            _condition = condition;
            _thenResult = result;
        }

        public Expr Otherwise(Expr result)
        {
            var method = ExprOpMethods.WhenThenOtherwiseOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _condition.Expression, _thenResult.Expression, result.Expression));
        }

        public Expr Otherwise(object literal) => Otherwise(Expr.Lit(literal));
    }

    public sealed class StringNamespace
    {
        private readonly Expr _expr;
        internal StringNamespace(Expr expr) => _expr = expr;

        public Expr Contains(string pattern)
        {
            var method = ExprOpMethods.Str_ContainsOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(pattern)));
        }

        public Expr Lengths()
        {
            var method = ExprOpMethods.Str_LengthsOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr StartsWith(string prefix)
        {
            var method = ExprOpMethods.Str_StartsWithOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(prefix)));
        }

        public Expr EndsWith(string suffix)
        {
            var method = ExprOpMethods.Str_EndsWithOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(suffix)));
        }

        public Expr ToUppercase()
        {
            var method = ExprOpMethods.Str_ToUpperOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr ToLowercase()
        {
            var method = ExprOpMethods.Str_ToLowerOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }
        public Expr Replace(string oldValue, string newValue)
        {
            var method = ExprOpMethods.Str_ReplaceOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(oldValue), System.Linq.Expressions.Expression.Constant(newValue)));
        }

        public Expr ReplaceAll(string oldValue, string newValue)
        {
            var method = ExprOpMethods.Str_ReplaceAllOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(oldValue), System.Linq.Expressions.Expression.Constant(newValue)));
        }

        public Expr Strip()
        {
            var method = ExprOpMethods.Str_StripOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr LStrip()
        {
            var method = ExprOpMethods.Str_LStripOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr RStrip()
        {
            var method = ExprOpMethods.Str_RStripOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Split(string separator)
        {
            var method = ExprOpMethods.Str_SplitOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(separator)));
        }

        public Expr Slice(int start, int? length = null)
        {
            var method = ExprOpMethods.Str_SliceOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(start), System.Linq.Expressions.Expression.Constant(length, typeof(int?))));
        }
        public Expr ToDate(string? format = null)
        {
            var method = ExprOpMethods.Str_ToDateOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(format, typeof(string))));
        }
        public Expr ToDatetime(string? format = null)
        {
            var method = ExprOpMethods.Str_ToDatetimeOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(format, typeof(string))));
        }
        public Expr Head(int n)
        {
            var method = ExprOpMethods.Str_HeadOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(n)));
        }

        public Expr Tail(int n)
        {
            var method = ExprOpMethods.Str_TailOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(n)));
        }

        public Expr PadStart(int width, char fillChar = ' ')
        {
            var method = ExprOpMethods.Str_PadStartOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(width), System.Linq.Expressions.Expression.Constant(fillChar)));
        }

        public Expr PadEnd(int width, char fillChar = ' ')
        {
            var method = ExprOpMethods.Str_PadEndOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(width), System.Linq.Expressions.Expression.Constant(fillChar)));
        }

        public Expr ToTitlecase()
        {
            var method = ExprOpMethods.Str_ToTitlecaseOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Extract(string pattern)
        {
            var method = ExprOpMethods.Str_ExtractOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(pattern)));
        }

        public Expr Reverse()
        {
            var method = ExprOpMethods.Str_ReverseOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }
        public Expr ExtractAll(string pattern)
        {
            var method = ExprOpMethods.Str_ExtractAllOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(pattern)));
        }

        public Expr JsonDecode()
        {
            var method = ExprOpMethods.Str_JsonDecodeOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr JsonEncode()
        {
            var method = ExprOpMethods.Str_JsonEncodeOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr ToView()
        {
            var method = ExprOpMethods.Str_ToViewOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }
    }

    public sealed class BinaryNamespace
    {
        private readonly Expr _expr;
        internal BinaryNamespace(Expr expr) => _expr = expr;

        public Expr Contains(byte[] pattern)
        {
            var method = ExprOpMethods.Bin_ContainsOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(pattern)));
        }

        public Expr Lengths()
        {
            var method = ExprOpMethods.Bin_LengthsOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Length() => Lengths();

        public Expr Encode(string encoding)
        {
            var method = ExprOpMethods.Bin_EncodeOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(encoding)));
        }

        public Expr Decode(string encoding)
        {
            var method = ExprOpMethods.Bin_DecodeOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(encoding)));
        }

        public Expr StartsWith(byte[] prefix)
        {
            var method = ExprOpMethods.Bin_StartsWithOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(prefix)));
        }

        public Expr EndsWith(byte[] suffix)
        {
            var method = ExprOpMethods.Bin_EndsWithOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(suffix)));
        }
    }

    public sealed class TemporalNamespace
    {
        private readonly Expr _expr;
        internal TemporalNamespace(Expr expr) => _expr = expr;

        public Expr SubtractDuration(Expr duration)
        {
            var method = ExprOpMethods.Temporal_SubtractDurationOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, duration.Expression));
        }

        public Expr Subtract(Expr other)
        {
            var method = ExprOpMethods.Temporal_SubtractOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, other.Expression));
        }

        public Expr Year()
        {
            var method = ExprOpMethods.YearOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Month()
        {
            var method = ExprOpMethods.MonthOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Day()
        {
            var method = ExprOpMethods.DayOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Hour()
        {
            var method = ExprOpMethods.HourOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Minute()
        {
            var method = ExprOpMethods.MinuteOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Second()
        {
            var method = ExprOpMethods.SecondOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Nanosecond()
        {
            var method = ExprOpMethods.NanosecondOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }
        public Expr Weekday()
        {
            var method = ExprOpMethods.WeekdayOp ?? ExprOpMethods.Dt_WeekdayOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Quarter()
        {
            var method = ExprOpMethods.QuarterOp ?? ExprOpMethods.Dt_QuarterOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr OffsetBy(string duration)
        {
            var method = ExprOpMethods.Dt_OffsetByOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(duration)));
        }

        public Expr Round(string every)
        {
            var method = ExprOpMethods.Dt_RoundOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(every)));
        }

        public Expr Epoch(string unit = "s")
        {
            var method = ExprOpMethods.Dt_EpochOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(unit)));
        }

        public Expr Truncate(string every)
        {
            var method = ExprOpMethods.Dt_TruncateOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(every)));
        }

        public Expr OrdinalDay()
        {
            var method = ExprOpMethods.Dt_OrdinalDayOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Timestamp(string unit = "ns")
        {
            var method = ExprOpMethods.Dt_TimestampOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(unit)));
        }

        public Expr WithTimeUnit(string unit)
        {
            var method = ExprOpMethods.Dt_WithTimeUnitOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(unit)));
        }

        public Expr CastTimeUnit(string unit)
        {
            var method = ExprOpMethods.Dt_CastTimeUnitOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(unit)));
        }

        public Expr MonthStart()
        {
            var method = ExprOpMethods.Dt_MonthStartOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr MonthEnd()
        {
            var method = ExprOpMethods.Dt_MonthEndOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr ConvertTimeZone(string targetTimeZoneId, string sourceTimeZoneId = "UTC")
        {
            var method = ExprOpMethods.Dt_ConvertTimeZoneOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(targetTimeZoneId), System.Linq.Expressions.Expression.Constant(sourceTimeZoneId)));
        }
    }

    public static class Aggregations
    {
        public static Expr Sum(this Expr e) => e.Sum();
        public static Expr Mean(this Expr e) => e.Mean();
        public static Expr Count(this Expr e) => e.Count();
        public static Expr NullCount(this Expr e) => e.NullCount();
        public static Expr ArgMin(this Expr e) => e.ArgMin();
        public static Expr ArgMax(this Expr e) => e.ArgMax();
    }
    public static class Functions
    {
        public static Expr Col(string name) => Expr.Col(name);
        public static Expr RollingMean(string name, int window) => Expr.Col(name).RollingMean(window);
        public static Expr RegexMatch(string name, string pattern) => Expr.RegexMatch(name, pattern);
    }

    public sealed class ListNamespace
    {
        private readonly Expr _expr;
        internal ListNamespace(Expr expr) => _expr = expr;

        public Expr Get(int index)
        {
            var method = ExprOpMethods.List_GetOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(index)));
        }

        public Expr Sum()
        {
            var method = ExprOpMethods.List_SumOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Mean()
        {
            var method = ExprOpMethods.List_MeanOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Min()
        {
            var method = ExprOpMethods.List_MinOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Max()
        {
            var method = ExprOpMethods.List_MaxOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Unique()
        {
            var method = ExprOpMethods.List_UniqueOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Contains(object value)
        {
            var method = ExprOpMethods.List_ContainsOp;
            // Box value types to match the 'object' parameter type
            var constExpr = System.Linq.Expressions.Expression.Constant(value, typeof(object));
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, constExpr));
        }

        public Expr Join(string separator)
        {
            var method = ExprOpMethods.List_JoinOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(separator)));
        }

        public Expr Lengths()
        {
            var method = ExprOpMethods.List_LengthsOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }
        public Expr Sort(bool descending = false)
        {
            var method = ExprOpMethods.List_SortOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(descending)));
        }

        public Expr Reverse()
        {
            var method = ExprOpMethods.List_ReverseOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }
        /// <summary>Apply an expression element-wise to each list. Equivalent to Python Polars' list.eval().</summary>
        public Expr Eval(Expr elementExpr)
        {
            var method = ExprOpMethods.List_EvalOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, elementExpr.Expression));
        }
        public Expr ArgMin()
        {
            var method = ExprOpMethods.List_ArgMinOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr ArgMax()
        {
            var method = ExprOpMethods.List_ArgMaxOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr Diff(int n = 1)
        {
            var method = ExprOpMethods.List_DiffOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(n)));
        }

        public Expr Shift(int n)
        {
            var method = ExprOpMethods.List_ShiftOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(n)));
        }

        public Expr Slice(int offset, int? length = null)
        {
            var method = ExprOpMethods.List_SliceOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(offset), System.Linq.Expressions.Expression.Constant(length, typeof(int?))));
        }
    }

    public sealed class StructNamespace
    {
        private readonly Expr _expr;
        internal StructNamespace(Expr expr) => _expr = expr;

        public Expr Field(string name)
        {
            var method = ExprOpMethods.Struct_FieldOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(name)));
        }
        public Expr RenameFields(string[] newNames)
        {
            var method = ExprOpMethods.Struct_RenameFieldsOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, System.Linq.Expressions.Expression.Constant(newNames)));
        }

        public Expr JsonEncode()
        {
            var method = ExprOpMethods.Struct_JsonEncodeOp;
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression));
        }

        public Expr WithFields(params Expr[] fieldExprs)
        {
            var method = ExprOpMethods.Struct_WithFieldsOp;
            var exprsArray = System.Linq.Expressions.Expression.Constant(fieldExprs, typeof(Expr[]));
            return new Expr(System.Linq.Expressions.Expression.Call(null, method, _expr.Expression, exprsArray));
        }
    }

    internal static class ExprOpMethods
    {
        internal static readonly System.Reflection.MethodInfo FunctionsCol = ((Func<string, Expr>)Functions.Col).Method;
        internal static readonly System.Reflection.MethodInfo AbsOp = ((Func<Expr, Expr>)Expr.AbsOp).Method;
        internal static readonly System.Reflection.MethodInfo AliasOp = ((Func<Expr, string, Expr>)Expr.AliasOp).Method;
        internal static readonly System.Reflection.MethodInfo AllOp = ((Func<Expr, Expr>)Expr.AllOp).Method;
        internal static readonly System.Reflection.MethodInfo AnyOp = ((Func<Expr, Expr>)Expr.AnyOp).Method;
        internal static readonly System.Reflection.MethodInfo ApproxNUniqueOp = ((Func<Expr, Expr>)Expr.ApproxNUniqueOp).Method;
        internal static readonly System.Reflection.MethodInfo ArgMaxOp = ((Func<Expr, Expr>)Expr.ArgMaxOp).Method;
        internal static readonly System.Reflection.MethodInfo ArgMinOp = ((Func<Expr, Expr>)Expr.ArgMinOp).Method;
        internal static readonly System.Reflection.MethodInfo Bin_ContainsOp = ((Func<Expr, byte[], Expr>)Expr.Bin_ContainsOp).Method;
        internal static readonly System.Reflection.MethodInfo Bin_DecodeOp = ((Func<Expr, string, Expr>)Expr.Bin_DecodeOp).Method;
        internal static readonly System.Reflection.MethodInfo Bin_EncodeOp = ((Func<Expr, string, Expr>)Expr.Bin_EncodeOp).Method;
        internal static readonly System.Reflection.MethodInfo Bin_EndsWithOp = ((Func<Expr, byte[], Expr>)Expr.Bin_EndsWithOp).Method;
        internal static readonly System.Reflection.MethodInfo Bin_LengthsOp = ((Func<Expr, Expr>)Expr.Bin_LengthsOp).Method;
        internal static readonly System.Reflection.MethodInfo Bin_StartsWithOp = ((Func<Expr, byte[], Expr>)Expr.Bin_StartsWithOp).Method;
        internal static readonly System.Reflection.MethodInfo BottomKOp = ((Func<Expr, int, Expr>)Expr.BottomKOp).Method;
        internal static readonly System.Reflection.MethodInfo CastOp = ((Func<Expr, Type, Expr>)Expr.CastOp).Method;
        internal static readonly System.Reflection.MethodInfo CbrtOp = ((Func<Expr, Expr>)Expr.CbrtOp).Method;
        internal static readonly System.Reflection.MethodInfo CeilOp = ((Func<Expr, Expr>)Expr.CeilOp).Method;
        internal static readonly System.Reflection.MethodInfo ClipOp = ((Func<Expr, double, double, Expr>)Expr.ClipOp).Method;
        internal static readonly System.Reflection.MethodInfo CoalesceOp = ((Func<Expr[], Expr>)Expr.CoalesceOp).Method;
        internal static readonly System.Reflection.MethodInfo Col = ((Func<string, Expr>)Expr.Col).Method;
        internal static readonly System.Reflection.MethodInfo ContainsOp = ((Func<Expr, object, Expr>)Expr.ContainsOp).Method;
        internal static readonly System.Reflection.MethodInfo CosOp = ((Func<Expr, Expr>)Expr.CosOp).Method;
        internal static readonly System.Reflection.MethodInfo CountOp = ((Func<Expr, Expr>)Expr.CountOp).Method;
        internal static readonly System.Reflection.MethodInfo CumCountOp = ((Func<Expr, bool, Expr>)Expr.CumCountOp).Method;
        internal static readonly System.Reflection.MethodInfo CumProdOp = ((Func<Expr, bool, Expr>)Expr.CumProdOp).Method;
        internal static readonly System.Reflection.MethodInfo DayOp = ((Func<Expr, Expr>)Expr.DayOp).Method;
        internal static readonly System.Reflection.MethodInfo DiffOp = ((Func<Expr, int, Expr>)Expr.DiffOp).Method;
        internal static readonly System.Reflection.MethodInfo DotOp = ((Func<Expr, Expr, Expr>)Expr.DotOp).Method;
        internal static readonly System.Reflection.MethodInfo DropNullsOp = ((Func<Expr, Expr>)Expr.DropNullsOp).Method;
        internal static readonly System.Reflection.MethodInfo Dt_CastTimeUnitOp = ((Func<Expr, string, Expr>)Expr.Dt_CastTimeUnitOp).Method;
        internal static readonly System.Reflection.MethodInfo Dt_ConvertTimeZoneOp = ((Func<Expr, string, string, Expr>)Expr.Dt_ConvertTimeZoneOp).Method;
        internal static readonly System.Reflection.MethodInfo Dt_EpochOp = ((Func<Expr, string, Expr>)Expr.Dt_EpochOp).Method;
        internal static readonly System.Reflection.MethodInfo Dt_MonthEndOp = ((Func<Expr, Expr>)Expr.Dt_MonthEndOp).Method;
        internal static readonly System.Reflection.MethodInfo Dt_MonthStartOp = ((Func<Expr, Expr>)Expr.Dt_MonthStartOp).Method;
        internal static readonly System.Reflection.MethodInfo Dt_OffsetByOp = ((Func<Expr, string, Expr>)Expr.Dt_OffsetByOp).Method;
        internal static readonly System.Reflection.MethodInfo Dt_OrdinalDayOp = ((Func<Expr, Expr>)Expr.Dt_OrdinalDayOp).Method;
        internal static readonly System.Reflection.MethodInfo Dt_QuarterOp = ((Func<Expr, Expr>)Expr.Dt_QuarterOp).Method;
        internal static readonly System.Reflection.MethodInfo Dt_RoundOp = ((Func<Expr, string, Expr>)Expr.Dt_RoundOp).Method;
        internal static readonly System.Reflection.MethodInfo Dt_TimestampOp = ((Func<Expr, string, Expr>)Expr.Dt_TimestampOp).Method;
        internal static readonly System.Reflection.MethodInfo Dt_TruncateOp = ((Func<Expr, string, Expr>)Expr.Dt_TruncateOp).Method;
        internal static readonly System.Reflection.MethodInfo Dt_WeekdayOp = ((Func<Expr, Expr>)Expr.Dt_WeekdayOp).Method;
        internal static readonly System.Reflection.MethodInfo Dt_WithTimeUnitOp = ((Func<Expr, string, Expr>)Expr.Dt_WithTimeUnitOp).Method;
        internal static readonly System.Reflection.MethodInfo DurationOp = ((Func<Expr, Expr>)Expr.DurationOp).Method;
        internal static readonly System.Reflection.MethodInfo EWMMeanOp = ((Func<Expr, double, Expr>)Expr.EWMMeanOp).Method;
        internal static readonly System.Reflection.MethodInfo EWMStdOp = ((Func<Expr, double, Expr>)Expr.EWMStdOp).Method;
        internal static readonly System.Reflection.MethodInfo ElementOp = ((Func<Expr>)Expr.ElementOp).Method;
        internal static readonly System.Reflection.MethodInfo EntropyOp = ((Func<Expr, Expr>)Expr.EntropyOp).Method;
        internal static readonly System.Reflection.MethodInfo ExpOp = ((Func<Expr, Expr>)Expr.ExpOp).Method;
        internal static readonly System.Reflection.MethodInfo ExpandingMaxOp = ((Func<Expr, Expr>)Expr.ExpandingMaxOp).Method;
        internal static readonly System.Reflection.MethodInfo ExpandingMeanOp = ((Func<Expr, Expr>)Expr.ExpandingMeanOp).Method;
        internal static readonly System.Reflection.MethodInfo ExpandingMinOp = ((Func<Expr, Expr>)Expr.ExpandingMinOp).Method;
        internal static readonly System.Reflection.MethodInfo ExpandingStdOp = ((Func<Expr, Expr>)Expr.ExpandingStdOp).Method;
        internal static readonly System.Reflection.MethodInfo ExpandingSumOp = ((Func<Expr, Expr>)Expr.ExpandingSumOp).Method;
        internal static readonly System.Reflection.MethodInfo FillNullExprOp = ((Func<Expr, Expr, Expr>)Expr.FillNullExprOp).Method;
        internal static readonly System.Reflection.MethodInfo FillNullLiteralOp = ((Func<Expr, object, Expr>)Expr.FillNullLiteralOp).Method;
        internal static readonly System.Reflection.MethodInfo FillNullOp = ((Func<Expr, FillStrategy, Expr>)Expr.FillNullOp).Method;
        internal static readonly System.Reflection.MethodInfo FirstOp = ((Func<Expr, Expr>)Expr.FirstOp).Method;
        internal static readonly System.Reflection.MethodInfo FloorOp = ((Func<Expr, Expr>)Expr.FloorOp).Method;
        internal static readonly System.Reflection.MethodInfo GatherEveryOp = ((Func<Expr, int, int, Expr>)Expr.GatherEveryOp).Method;
        internal static readonly System.Reflection.MethodInfo HashOp = ((Func<Expr, Expr>)Expr.HashOp).Method;
        internal static readonly System.Reflection.MethodInfo HourOp = ((Func<Expr, Expr>)Expr.HourOp).Method;
        internal static readonly System.Reflection.MethodInfo IsBetweenExprOp = ((Func<Expr, Expr, Expr, string, Expr>)Expr.IsBetweenExprOp).Method;
        internal static readonly System.Reflection.MethodInfo IsBetweenOp = ((Func<Expr, object, object, string, Expr>)Expr.IsBetweenOp).Method;
        internal static readonly System.Reflection.MethodInfo IsDuplicatedOp = ((Func<Expr, Expr>)Expr.IsDuplicatedOp).Method;
        internal static readonly System.Reflection.MethodInfo IsFiniteOp = ((Func<Expr, Expr>)Expr.IsFiniteOp).Method;
        internal static readonly System.Reflection.MethodInfo IsFirstOp = ((Func<Expr, Expr>)Expr.IsFirstOp).Method;
        internal static readonly System.Reflection.MethodInfo IsInExprOp = ((Func<Expr, Expr, Expr>)Expr.IsInExprOp).Method;
        internal static readonly System.Reflection.MethodInfo IsInOp = ((Func<Expr, object[], Expr>)Expr.IsInOp).Method;
        internal static readonly System.Reflection.MethodInfo IsInfiniteOp = ((Func<Expr, Expr>)Expr.IsInfiniteOp).Method;
        internal static readonly System.Reflection.MethodInfo IsNanOp = ((Func<Expr, Expr>)Expr.IsNanOp).Method;
        internal static readonly System.Reflection.MethodInfo IsNotNanOp = ((Func<Expr, Expr>)Expr.IsNotNanOp).Method;
        internal static readonly System.Reflection.MethodInfo IsNotNullOp = ((Func<Expr, Expr>)Expr.IsNotNullOp).Method;
        internal static readonly System.Reflection.MethodInfo IsNullOp = ((Func<Expr, Expr>)Expr.IsNullOp).Method;
        internal static readonly System.Reflection.MethodInfo IsUniqueOp = ((Func<Expr, Expr>)Expr.IsUniqueOp).Method;
        internal static readonly System.Reflection.MethodInfo JoinStringOp = ((Func<Expr, string, Expr>)Expr.JoinStringOp).Method;
        internal static readonly System.Reflection.MethodInfo LastOp = ((Func<Expr, Expr>)Expr.LastOp).Method;
        internal static readonly System.Reflection.MethodInfo List_ArgMaxOp = ((Func<Expr, Expr>)Expr.List_ArgMaxOp).Method;
        internal static readonly System.Reflection.MethodInfo List_ArgMinOp = ((Func<Expr, Expr>)Expr.List_ArgMinOp).Method;
        internal static readonly System.Reflection.MethodInfo List_ContainsOp = ((Func<Expr, object, Expr>)Expr.List_ContainsOp).Method;
        internal static readonly System.Reflection.MethodInfo List_DiffOp = ((Func<Expr, int, Expr>)Expr.List_DiffOp).Method;
        internal static readonly System.Reflection.MethodInfo List_EvalOp = ((Func<Expr, Expr, Expr>)Expr.List_EvalOp).Method;
        internal static readonly System.Reflection.MethodInfo List_GetOp = ((Func<Expr, int, Expr>)Expr.List_GetOp).Method;
        internal static readonly System.Reflection.MethodInfo List_JoinOp = ((Func<Expr, string, Expr>)Expr.List_JoinOp).Method;
        internal static readonly System.Reflection.MethodInfo List_LengthsOp = ((Func<Expr, Expr>)Expr.List_LengthsOp).Method;
        internal static readonly System.Reflection.MethodInfo List_MaxOp = ((Func<Expr, Expr>)Expr.List_MaxOp).Method;
        internal static readonly System.Reflection.MethodInfo List_MeanOp = ((Func<Expr, Expr>)Expr.List_MeanOp).Method;
        internal static readonly System.Reflection.MethodInfo List_MinOp = ((Func<Expr, Expr>)Expr.List_MinOp).Method;
        internal static readonly System.Reflection.MethodInfo List_ReverseOp = ((Func<Expr, Expr>)Expr.List_ReverseOp).Method;
        internal static readonly System.Reflection.MethodInfo List_ShiftOp = ((Func<Expr, int, Expr>)Expr.List_ShiftOp).Method;
        internal static readonly System.Reflection.MethodInfo List_SliceOp = ((Func<Expr, int, int?, Expr>)Expr.List_SliceOp).Method;
        internal static readonly System.Reflection.MethodInfo List_SortOp = ((Func<Expr, bool, Expr>)Expr.List_SortOp).Method;
        internal static readonly System.Reflection.MethodInfo List_SumOp = ((Func<Expr, Expr>)Expr.List_SumOp).Method;
        internal static readonly System.Reflection.MethodInfo List_UniqueOp = ((Func<Expr, Expr>)Expr.List_UniqueOp).Method;
        internal static readonly System.Reflection.MethodInfo LitOp = ((Func<object, Expr>)Expr.LitOp).Method;
        internal static readonly System.Reflection.MethodInfo Log10Op = ((Func<Expr, Expr>)Expr.Log10Op).Method;
        internal static readonly System.Reflection.MethodInfo Log1pOp = ((Func<Expr, Expr>)Expr.Log1pOp).Method;
        internal static readonly System.Reflection.MethodInfo LogOp = ((Func<Expr, Expr>)Expr.LogOp).Method;
        internal static readonly System.Reflection.MethodInfo MapElementsOp = ((Func<Expr, Func<object?, object?>, Type, Expr>)Expr.MapElementsOp).Method;
        internal static readonly System.Reflection.MethodInfo MaxOp = ((Func<Expr, Expr>)Expr.MaxOp).Method;
        internal static readonly System.Reflection.MethodInfo MeanOp = ((Func<Expr, Expr>)Expr.MeanOp).Method;
        internal static readonly System.Reflection.MethodInfo MedianOp = ((Func<Expr, Expr>)Expr.MedianOp).Method;
        internal static readonly System.Reflection.MethodInfo MinOp = ((Func<Expr, Expr>)Expr.MinOp).Method;
        internal static readonly System.Reflection.MethodInfo MinuteOp = ((Func<Expr, Expr>)Expr.MinuteOp).Method;
        internal static readonly System.Reflection.MethodInfo MonthOp = ((Func<Expr, Expr>)Expr.MonthOp).Method;
        internal static readonly System.Reflection.MethodInfo NUniqueOp = ((Func<Expr, Expr>)Expr.NUniqueOp).Method;
        internal static readonly System.Reflection.MethodInfo NanosecondOp = ((Func<Expr, Expr>)Expr.NanosecondOp).Method;
        internal static readonly System.Reflection.MethodInfo NullCountOp = ((Func<Expr, Expr>)Expr.NullCountOp).Method;
        internal static readonly System.Reflection.MethodInfo OverOp = ((Func<Expr, string[], Expr>)Expr.OverOp).Method;
        internal static readonly System.Reflection.MethodInfo PctChangeOp = ((Func<Expr, int, Expr>)Expr.PctChangeOp).Method;
        internal static readonly System.Reflection.MethodInfo PowExprOp = ((Func<Expr, Expr, Expr>)Expr.PowExprOp).Method;
        internal static readonly System.Reflection.MethodInfo PowOp = ((Func<Expr, double, Expr>)Expr.PowOp).Method;
        internal static readonly System.Reflection.MethodInfo QuantileOp = ((Func<Expr, double, Expr>)Expr.QuantileOp).Method;
        internal static readonly System.Reflection.MethodInfo QuarterOp = ((Func<Expr, Expr>)Expr.QuarterOp).Method;
        internal static readonly System.Reflection.MethodInfo RankOp = ((Func<Expr, bool, Expr>)Expr.RankOp).Method;
        internal static readonly System.Reflection.MethodInfo RegexMatchOp = ((Func<string, string, Expr>)Expr.RegexMatchOp).Method;
        internal static readonly System.Reflection.MethodInfo ReinterpretOp = ((Func<Expr, Type, Expr>)Expr.ReinterpretOp).Method;
        internal static readonly System.Reflection.MethodInfo RollingMaxOp = ((Func<Expr, int, Expr>)Expr.RollingMaxOp).Method;
        internal static readonly System.Reflection.MethodInfo RollingMeanOp = ((Func<Expr, int, Expr>)Expr.RollingMeanOp).Method;
        internal static readonly System.Reflection.MethodInfo RollingMinOp = ((Func<Expr, int, Expr>)Expr.RollingMinOp).Method;
        internal static readonly System.Reflection.MethodInfo RollingStdOp = ((Func<Expr, int, Expr>)Expr.RollingStdOp).Method;
        internal static readonly System.Reflection.MethodInfo RollingSumOp = ((Func<Expr, int, Expr>)Expr.RollingSumOp).Method;
        internal static readonly System.Reflection.MethodInfo RoundOp = ((Func<Expr, int, Expr>)Expr.RoundOp).Method;
        internal static readonly System.Reflection.MethodInfo SearchSortedOp = ((Func<Expr, Expr, Expr>)Expr.SearchSortedOp).Method;
        internal static readonly System.Reflection.MethodInfo SecondOp = ((Func<Expr, Expr>)Expr.SecondOp).Method;
        internal static readonly System.Reflection.MethodInfo ShiftOp = ((Func<Expr, int, Expr>)Expr.ShiftOp).Method;
        internal static readonly System.Reflection.MethodInfo SignOp = ((Func<Expr, Expr>)Expr.SignOp).Method;
        internal static readonly System.Reflection.MethodInfo SinOp = ((Func<Expr, Expr>)Expr.SinOp).Method;
        internal static readonly System.Reflection.MethodInfo SliceOp = ((Func<Expr, int, int?, Expr>)Expr.SliceOp).Method;
        internal static readonly System.Reflection.MethodInfo SqrtOp = ((Func<Expr, Expr>)Expr.SqrtOp).Method;
        internal static readonly System.Reflection.MethodInfo StdOp = ((Func<Expr, Expr>)Expr.StdOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_ContainsOp = ((Func<Expr, string, Expr>)Expr.Str_ContainsOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_EndsWithOp = ((Func<Expr, string, Expr>)Expr.Str_EndsWithOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_ExtractAllOp = ((Func<Expr, string, Expr>)Expr.Str_ExtractAllOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_ExtractOp = ((Func<Expr, string, Expr>)Expr.Str_ExtractOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_HeadOp = ((Func<Expr, int, Expr>)Expr.Str_HeadOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_JsonDecodeOp = ((Func<Expr, Expr>)Expr.Str_JsonDecodeOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_JsonEncodeOp = ((Func<Expr, Expr>)Expr.Str_JsonEncodeOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_LStripOp = ((Func<Expr, Expr>)Expr.Str_LStripOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_LengthsOp = ((Func<Expr, Expr>)Expr.Str_LengthsOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_PadEndOp = ((Func<Expr, int, char, Expr>)Expr.Str_PadEndOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_PadStartOp = ((Func<Expr, int, char, Expr>)Expr.Str_PadStartOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_RStripOp = ((Func<Expr, Expr>)Expr.Str_RStripOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_ReplaceAllOp = ((Func<Expr, string, string, Expr>)Expr.Str_ReplaceAllOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_ReplaceOp = ((Func<Expr, string, string, Expr>)Expr.Str_ReplaceOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_ReverseOp = ((Func<Expr, Expr>)Expr.Str_ReverseOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_SliceOp = ((Func<Expr, int, int?, Expr>)Expr.Str_SliceOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_SplitOp = ((Func<Expr, string, Expr>)Expr.Str_SplitOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_StartsWithOp = ((Func<Expr, string, Expr>)Expr.Str_StartsWithOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_StripOp = ((Func<Expr, Expr>)Expr.Str_StripOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_TailOp = ((Func<Expr, int, Expr>)Expr.Str_TailOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_ToDateOp = ((Func<Expr, string?, Expr>)Expr.Str_ToDateOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_ToDatetimeOp = ((Func<Expr, string?, Expr>)Expr.Str_ToDatetimeOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_ToLowerOp = ((Func<Expr, Expr>)Expr.Str_ToLowerOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_ToTitlecaseOp = ((Func<Expr, Expr>)Expr.Str_ToTitlecaseOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_ToUpperOp = ((Func<Expr, Expr>)Expr.Str_ToUpperOp).Method;
        internal static readonly System.Reflection.MethodInfo Str_ToViewOp = ((Func<Expr, Expr>)Expr.Str_ToViewOp).Method;
        internal static readonly System.Reflection.MethodInfo Struct_FieldOp = ((Func<Expr, string, Expr>)Expr.Struct_FieldOp).Method;
        internal static readonly System.Reflection.MethodInfo Struct_JsonEncodeOp = ((Func<Expr, Expr>)Expr.Struct_JsonEncodeOp).Method;
        internal static readonly System.Reflection.MethodInfo Struct_RenameFieldsOp = ((Func<Expr, string[], Expr>)Expr.Struct_RenameFieldsOp).Method;
        internal static readonly System.Reflection.MethodInfo Struct_WithFieldsOp = ((Func<Expr, Expr[], Expr>)Expr.Struct_WithFieldsOp).Method;
        internal static readonly System.Reflection.MethodInfo SumOp = ((Func<Expr, Expr>)Expr.SumOp).Method;
        internal static readonly System.Reflection.MethodInfo TanOp = ((Func<Expr, Expr>)Expr.TanOp).Method;
        internal static readonly System.Reflection.MethodInfo Temporal_SubtractDurationOp = ((Func<Expr, Expr, Expr>)Expr.Temporal_SubtractDurationOp).Method;
        internal static readonly System.Reflection.MethodInfo Temporal_SubtractOp = ((Func<Expr, Expr, Expr>)Expr.Temporal_SubtractOp).Method;
        internal static readonly System.Reflection.MethodInfo TopKOp = ((Func<Expr, int, Expr>)Expr.TopKOp).Method;
        internal static readonly System.Reflection.MethodInfo TotalDaysOp = ((Func<Expr, Expr>)Expr.TotalDaysOp).Method;
        internal static readonly System.Reflection.MethodInfo TotalHoursOp = ((Func<Expr, Expr>)Expr.TotalHoursOp).Method;
        internal static readonly System.Reflection.MethodInfo TotalSecondsOp = ((Func<Expr, Expr>)Expr.TotalSecondsOp).Method;
        internal static readonly System.Reflection.MethodInfo UniqueOp = ((Func<Expr, Expr>)Expr.UniqueOp).Method;
        internal static readonly System.Reflection.MethodInfo ValueCountsOp = ((Func<Expr, bool, bool, Expr>)Expr.ValueCountsOp).Method;
        internal static readonly System.Reflection.MethodInfo VarOp = ((Func<Expr, Expr>)Expr.VarOp).Method;
        internal static readonly System.Reflection.MethodInfo WeekdayOp = ((Func<Expr, Expr>)Expr.WeekdayOp).Method;
        internal static readonly System.Reflection.MethodInfo WhenThenOtherwiseOp = ((Func<Expr, Expr, Expr, Expr>)Expr.WhenThenOtherwiseOp).Method;
        internal static readonly System.Reflection.MethodInfo YearOp = ((Func<Expr, Expr>)Expr.YearOp).Method;
    }
}
