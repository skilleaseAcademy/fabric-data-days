[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "products_DataDestination", IsNewTarget = false], Settings = [Kind = "Manual", AllowCreation = false, ColumnSettings = [Mappings = {[SourceColumnName = "product_id", DestinationColumnName = "product_id"], [SourceColumnName = "product_name", DestinationColumnName = "product_name"], [SourceColumnName = "category", DestinationColumnName = "category"], [SourceColumnName = "supplier", DestinationColumnName = "supplier"], [SourceColumnName = "active", DestinationColumnName = "active"], [SourceColumnName = "ingest_date", DestinationColumnName = "ingest_date"]}], DynamicSchema = false, UpdateMethod = [Kind = "Replace"], TypeSettings = [Kind = "Table"]]]}]
shared products = let
  Source = Csv.Document(Web.Contents("https://raw.githubusercontent.com/skilleaseAcademy/fabric-data-days/refs/heads/main/products.csv"), [Delimiter = ",", Columns = 6, QuoteStyle = QuoteStyle.None]),
  #"Promoted headers" = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
  #"Changed column type" = Table.TransformColumnTypes(#"Promoted headers", {{"product_id", type text}, {"product_name", type text}, {"category", type text}, {"list_price", type text}, {"supplier", type text}, {"active", type logical}}),
  #"Replaced value" = Table.ReplaceValue(#"Changed column type", "USD ", "", Replacer.ReplaceText, {"list_price"}),
  #"Filtered rows" = Table.SelectRows(#"Replaced value", each ([product_name] <> "")),
  #"Added custom" = Table.TransformColumnTypes(Table.AddColumn(#"Filtered rows", "ingest_date", each DateTime.LocalNow()), {{"ingest_date", type datetime}})
in
  #"Added custom";
shared products_DataDestination = let
  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false, HierarchicalNavigation = true, EnableVorder = true, OutputMetadataRefresh = true]),
  Navigation_1 = Pattern{[workspaceId = "."]}[Data],
  Navigation_2 = Navigation_1{[lakehouseName = "sales_lakehouse"]}[Data],
  Navigation_3 = Navigation_2{[Id = "dbo", ItemKind = "Schema"]}[Data],
  TableNavigation = Navigation_3{[Id = "Products", ItemKind = "Table"]}[Data]
in
  TableNavigation;
