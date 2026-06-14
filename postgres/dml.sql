INSERT INTO device_type (id, type_code, type_name) VALUES
    (1, 'climate_station', 'Климатическая станция'),
    (2, 'greenhouse_probe', 'Датчик теплицы'),
    (3, 'warehouse_sensor', 'Складской датчик'),
    (4, 'street_meter', 'Уличный измеритель')
ON CONFLICT (id) DO UPDATE
SET type_code = EXCLUDED.type_code,
    type_name = EXCLUDED.type_name;

