"""Reconciled objects: gold table name, SQL Server source object, columns in DDL order, business key."""
import re
from dataclasses import dataclass, field

INT, DECIMAL, DATE, TIMESTAMP, STRING = "INT", "DECIMAL", "DATE", "TIMESTAMP", "STRING"


@dataclass(frozen=True)
class ReconSpec:
    name: str
    kind: str
    source: str
    columns: tuple
    key: tuple = field(default=())
    # Proc replayed once per value: (gold parameter column, proc parameter, T-SQL query listing the values).
    param: tuple = field(default=())

    @property
    def column_names(self):
        return [c for c, _ in self.columns]

    @property
    def column_types(self):
        return [t for _, t in self.columns]


SPECS = (
    ReconSpec("dim_branch", "table", "dbo.DimBranch",
              (("BranchID", INT), ("BranchName", STRING), ("BranchLocation", STRING)), ("BranchID",)),
    ReconSpec("dim_account", "table", "dbo.DimAccount",
              (("AccountID", INT), ("CustomerID", INT), ("AccountType", STRING), ("Balance", DECIMAL),
               ("DateOpened", DATE), ("Status", STRING)), ("AccountID",)),
    ReconSpec("dim_customer", "table", "dbo.DimCustomer",
              (("CustomerID", INT), ("CustomerName", STRING), ("Address", STRING), ("CityName", STRING),
               ("StateName", STRING), ("Age", INT), ("Gender", STRING), ("Email", STRING)), ("CustomerID",)),
    ReconSpec("fact_transaction", "table", "dbo.FactTransaction",
              (("TransactionID", INT), ("AccountID", INT), ("TransactionDate", TIMESTAMP), ("Amount", DECIMAL),
               ("TransactionType", STRING), ("BranchID", INT)), ("TransactionID",)),
    ReconSpec("rpt_daily_transaction", "proc",
              "dbo.sp_DailyTransaction @start_date='1900-01-01', @end_date='9999-12-31'",
              (("Date", DATE), ("TotalTransactions", INT), ("TotalAmount", DECIMAL)), ("Date",)),
    ReconSpec("rpt_balance_per_customer", "proc",
              "dbo.sp_BalancePerCustomer @customer_name=<each DISTINCT DimCustomer.CustomerName>",
              (("ParamCustomerName", STRING), ("CustomerName", STRING), ("AccountType", STRING),
               ("InitialBalance", DECIMAL), ("CurrentBalance", DECIMAL)),
              ("ParamCustomerName", "CustomerName", "AccountType"),
              ("ParamCustomerName", "customer_name", "SELECT DISTINCT CustomerName FROM dbo.DimCustomer")),
)

SPECS_BY_NAME = {s.name: s for s in SPECS}


def norm(name):
    """Engine-neutral column/table identity: `TotalAmount`, `total_amount`, `TOTALAMOUNT` all match."""
    return re.sub(r"[^a-z0-9]", "", name.lower())
