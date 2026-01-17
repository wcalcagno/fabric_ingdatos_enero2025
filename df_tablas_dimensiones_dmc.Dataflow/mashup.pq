[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
shared temperatura_dmc = let
  Origen = Lakehouse.Contents(null),
  Navegación = Origen{[workspaceId = "0fb31dcd-c416-4463-bd90-6a5ba627b962"]}[Data],
  #"Navegación 1" = Navegación{[lakehouseId = "0930ce48-88eb-4116-ae95-2a2cc155b363"]}[Data],
  #"Navegación 2" = #"Navegación 1"{[Id = "temperatura_dmc", ItemKind = "Table"]}[Data]
in
  #"Navegación 2";
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "dim_estaciones_DataDestination", IsNewTarget = false], Settings = [Kind = "Manual", AllowCreation = false, ColumnSettings = [Mappings = {[SourceColumnName = "latitud", DestinationColumnName = "latitud"], [SourceColumnName = "longitud", DestinationColumnName = "longitud"], [SourceColumnName = "CodigoNacional", DestinationColumnName = "CodigoNacional"], [SourceColumnName = "nombreEstacion", DestinationColumnName = "nombreEstacion"]}], DynamicSchema = false, UpdateMethod = [Kind = "Replace"], TypeSettings = [Kind = "Table"]]]}]
shared dim_estaciones = let
  Origen = temperatura_dmc,
  #"Columnas quitadas" = Table.RemoveColumns(Origen, {"time", "Ts_Valor"}),
  #"Duplicados quitados" = Table.Distinct(#"Columnas quitadas", {"CodigoNacional"}),
  #"Tipo de columna cambiado" = Table.TransformColumnTypes(#"Duplicados quitados", {{"CodigoNacional", Int64.Type}})
in
  #"Tipo de columna cambiado";
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "dim_tiempo_DataDestination", IsNewTarget = false], Settings = [Kind = "Manual", AllowCreation = false, ColumnSettings = [Mappings = {[SourceColumnName = "time", DestinationColumnName = "time"], [SourceColumnName = "Fecha", DestinationColumnName = "Fecha"], [SourceColumnName = "Día de la semana", DestinationColumnName = "Día de la semana"], [SourceColumnName = "Nombre del día", DestinationColumnName = "Nombre del día"], [SourceColumnName = "Mes", DestinationColumnName = "Mes"], [SourceColumnName = "Nombre del mes", DestinationColumnName = "Nombre del mes"], [SourceColumnName = "Inicio del mes", DestinationColumnName = "Inicio del mes"], [SourceColumnName = "Final del mes", DestinationColumnName = "Final del mes"]}], DynamicSchema = false, UpdateMethod = [Kind = "Replace"], TypeSettings = [Kind = "Table"]]]}]
shared dim_tiempo = let
  Origen = temperatura_dmc,
  #"Se han quitado otras columnas." = Table.SelectColumns(Origen, {"time"}),
  #"Duplicados quitados" = Table.Distinct(#"Se han quitado otras columnas.", {"time"}),
  #"Fecha insertada" = Table.AddColumn(#"Duplicados quitados", "Fecha", each DateTime.Date([time]), type nullable date),
  #"Hora insertada" = Table.AddColumn(#"Fecha insertada", "Tiempo", each DateTime.Time([time]), type nullable time),
  #"Día de la semana insertado" = Table.AddColumn(#"Hora insertada", "Día de la semana", each Date.DayOfWeek([time], Day.Monday) + 1, Int64.Type)
,
  #"Nombre del día insertado" = Table.AddColumn(#"Día de la semana insertado", "Nombre del día", each Date.DayOfWeekName([time]), type nullable text),
  #"Mes insertado" = Table.AddColumn(#"Nombre del día insertado", "Mes", each Date.Month([time]), type nullable number),
  #"Nombre del mes insertado" = Table.AddColumn(#"Mes insertado", "Nombre del mes", each Date.MonthName([time]), type nullable text),
  #"Inicio del mes insertado" = Table.AddColumn(#"Nombre del mes insertado", "Inicio del mes", each Date.StartOfMonth([time]), type nullable datetime),
  #"Final del mes insertado" = Table.AddColumn(#"Inicio del mes insertado", "Final del mes", each Date.EndOfMonth([time]), type nullable datetime),
  #"Tipo de columna cambiado" = Table.TransformColumnTypes(#"Final del mes insertado", {{"Final del mes", type date}, {"Inicio del mes", type date}}),
  #"Columnas con nombre cambiado" = Table.RenameColumns(#"Tipo de columna cambiado", {{"Tiempo", "Hora"}})
in
  #"Columnas con nombre cambiado";
shared dim_tiempo_DataDestination = let
  Pattern = Lakehouse.Contents([HierarchicalNavigation = null, CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "0fb31dcd-c416-4463-bd90-6a5ba627b962"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "bad6b860-d55f-4db5-9862-683be9663c4f"]}[Data],
  TableNavigation = Navigation_2{[Id = "dim_tiempo", ItemKind = "Table"]}[Data]
in
  TableNavigation;
shared dim_estaciones_DataDestination = let
  Pattern = Lakehouse.Contents([HierarchicalNavigation = null, CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "0fb31dcd-c416-4463-bd90-6a5ba627b962"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "bad6b860-d55f-4db5-9862-683be9663c4f"]}[Data],
  TableNavigation = Navigation_2{[Id = "dim_estaciones", ItemKind = "Table"]}[Data]
in
  TableNavigation;
