[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
shared dim_estaciones = let
  Origen = Lakehouse.Contents(null),
  Navegación = Origen{[workspaceId = "0fb31dcd-c416-4463-bd90-6a5ba627b962"]}[Data],
  #"Navegación 1" = Navegación{[lakehouseId = "bad6b860-d55f-4db5-9862-683be9663c4f"]}[Data],
  #"Navegación 2" = #"Navegación 1"{[Id = "dim_estaciones", ItemKind = "Table"]}[Data]
in
  #"Navegación 2";
shared dim_tiempo = let
  Origen = Lakehouse.Contents(null),
  Navegación = Origen{[workspaceId = "0fb31dcd-c416-4463-bd90-6a5ba627b962"]}[Data],
  #"Navegación 1" = Navegación{[lakehouseId = "bad6b860-d55f-4db5-9862-683be9663c4f"]}[Data],
  #"Navegación 2" = #"Navegación 1"{[Id = "dim_tiempo", ItemKind = "Table"]}[Data]
in
  #"Navegación 2";
shared ft_temperatura_dmc = let
  Origen = Lakehouse.Contents(null),
  Navegación = Origen{[workspaceId = "0fb31dcd-c416-4463-bd90-6a5ba627b962"]}[Data],
  #"Navegación 1" = Navegación{[lakehouseId = "bad6b860-d55f-4db5-9862-683be9663c4f"]}[Data],
  #"Navegación 2" = #"Navegación 1"{[Id = "ft_temperatura_dmc", ItemKind = "Table"]}[Data]
in
  #"Navegación 2";
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "ft_temperatura_dmc (2)_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared #"ft_temperatura_dmc (2)" = let
  Origen = ft_temperatura_dmc,
  #"Consultas combinadas" = Table.NestedJoin(Origen, {"time"}, dim_tiempo, {"time"}, "dim_tiempo", JoinKind.LeftOuter),
  #"dim_tiempo expandido" = Table.ExpandTableColumn(#"Consultas combinadas", "dim_tiempo", {"Mes"}, {"Mes"}),
  #"Año insertado" = Table.AddColumn(#"dim_tiempo expandido", "Año", each Date.Year([time]), type nullable number),
  #"Inserted Merged Column" = Table.AddColumn(#"Año insertado", "Merged", each Text.Combine({Text.From([Año], "es"), " - ", Text.From([Mes], "es"), " "}), type text),
  #"Columnas con nombre cambiado" = Table.RenameColumns(#"Inserted Merged Column", {{"Merged", "Periodo"}}),
  #"Filas agrupadas" = Table.Group(#"Columnas con nombre cambiado", {"Periodo", "CodigoNacional"}, {{"t_maxima", each List.Max([Ts_Valor]), type nullable number}, {"t_minima", each List.Min([Ts_Valor]), type nullable number}}),
  #"Consultas combinadas 1" = Table.NestedJoin(#"Filas agrupadas", {"CodigoNacional"}, dim_estaciones, {"CodigoNacional"}, "dim_estaciones", JoinKind.LeftOuter),
  #"dim_estaciones expandido" = Table.ExpandTableColumn(#"Consultas combinadas 1", "dim_estaciones", {"nombreEstacion"}, {"nombreEstacion"})
in
  #"dim_estaciones expandido";
shared #"ft_temperatura_dmc (2)_DataDestination" = let
  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "0fb31dcd-c416-4463-bd90-6a5ba627b962"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "89e96cd1-e650-4dbf-b680-56df2459391d"]}[Data],
  TableNavigation = Navigation_2{[Id = "ml_training_agregacion_temp_dmc", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
