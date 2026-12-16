-- The demo's business transaction, as the sales application would run it: an order is created (header
-- and two lines), changed (a quantity and the ship method), then cancelled and deleted.
-- sqlcmd -v STEP=create|change|delete
USE AdventureWorks2022;
SET NOCOUNT ON;
SET QUOTED_IDENTIFIER ON;
IF '$(STEP)' = 'create'
BEGIN
  BEGIN TRANSACTION;
  INSERT INTO Sales.SalesOrderHeader (RevisionNumber, OrderDate, DueDate, Status, OnlineOrderFlag,
      CustomerID, BillToAddressID, ShipToAddressID, ShipMethodID, SubTotal, TaxAmt, Freight, Comment)
  VALUES (1, '2026-12-16', '2026-12-28', 1, 1, 29825, 985, 985, 5, 0, 0, 0, N'ekos-cdc demo order');
  DECLARE @id int = SCOPE_IDENTITY();
  INSERT INTO Sales.SalesOrderDetail (SalesOrderID, OrderQty, ProductID, SpecialOfferID, UnitPrice, UnitPriceDiscount)
  VALUES (@id, 2, 776, 1, 2024.994, 0), (@id, 1, 777, 1, 2024.994, 0);
  UPDATE Sales.SalesOrderHeader SET SubTotal = 6074.982, TaxAmt = 485.9986, Freight = 151.8746 WHERE SalesOrderID = @id;
  COMMIT;
  SELECT @id AS created_order;
END
IF '$(STEP)' = 'change'
BEGIN
  DECLARE @c int = (SELECT MAX(SalesOrderID) FROM Sales.SalesOrderHeader WHERE Comment = N'ekos-cdc demo order');
  BEGIN TRANSACTION;
  UPDATE Sales.SalesOrderDetail SET OrderQty = 3 WHERE SalesOrderID = @c AND ProductID = 776;
  UPDATE Sales.SalesOrderHeader SET ShipMethodID = 1, SubTotal = 8099.976, RevisionNumber = 2 WHERE SalesOrderID = @c;
  COMMIT;
  SELECT @c AS changed_order;
END
IF '$(STEP)' = 'delete'
BEGIN
  DECLARE @d int = (SELECT MAX(SalesOrderID) FROM Sales.SalesOrderHeader WHERE Comment = N'ekos-cdc demo order');
  BEGIN TRANSACTION;
  DELETE FROM Sales.SalesOrderDetail WHERE SalesOrderID = @d;
  DELETE FROM Sales.SalesOrderHeader WHERE SalesOrderID = @d;
  COMMIT;
  SELECT @d AS deleted_order;
END
