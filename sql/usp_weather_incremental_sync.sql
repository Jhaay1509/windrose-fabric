CREATE PROCEDURE dbo.usp_weather_incremental_sync
    @last_watermark DATETIME2(6),
    @upper_watermark DATETIME2(6)
AS
BEGIN
    SET NOCOUNT ON;

    BEGIN TRY
        BEGIN TRAN;

        -- Ensure the checkpoint has not changed.
        IF NOT EXISTS (
            SELECT 1
            FROM dbo.weather_wm_control
            WHERE pipeline_name = 'weather_wm_demo'
              AND last_successful_watermark = @last_watermark
        )
            THROW 51001, 'Watermark has changed.', 1;

        -- Apply only changed source records.
        MERGE dbo.weather_wm_target AS t
        USING (
            SELECT
                city,
                forecast_date,
                avg_temp_c
            FROM dbo.weather_wm_source
            WHERE modified_at > @last_watermark
              AND modified_at <= @upper_watermark
        ) AS s

        ON t.city = s.city
           AND t.forecast_date = s.forecast_date

        WHEN MATCHED THEN
            UPDATE SET
                t.avg_temp_c = s.avg_temp_c

        WHEN NOT MATCHED BY TARGET THEN
            INSERT (
                city,
                forecast_date,
                avg_temp_c
            )
            VALUES (
                s.city,
                s.forecast_date,
                s.avg_temp_c
            );

        -- Advance only after successful MERGE.
        UPDATE dbo.weather_wm_control
        SET last_successful_watermark = @upper_watermark
        WHERE pipeline_name = 'weather_wm_demo';

        COMMIT TRAN;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0
