/*
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SUMMARY
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Created Date: 01/07/2026
Descripcion: Esta query identifica las ventas de BGBA y Naranja para todos los canales: Telemarketing, Asistida/Sucursal, Autogestiones/Digital y Agentes de Seguro. Se realiza medicion sobre cantidades y facturacion. Para la parte de facturacion se suman los Upgrades, los cuales no cuentan a niven cantidades. Posteriormente en otro proceso se realiza la unificación con los objetivos.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
DEPENDECIES AND RELATED PROGRAMS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

• Ventas Individuos: Unificacion con Frecast

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
PRODUCTS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  #  | Table                                     | Type               | Process          | Description
  ---|-------------------------------------------+--------------------+------------------+------------------------------
  01 | hive_metastore.ventas_individuos.ventas   | CREATE OR REPLACE  |  Job             |

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SOURCES
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  #  | Schema                             | Table                               | Use
  ---|------------------------------------+-------------------------------------+------------------------
  01 | prod_gold_summarized.migs_upgraded |certificados                         |
  02 | prod_gold_summarized.migs_upgraded |emision                              |
  03 | prod_bronze.edw_presentation       |dim_polizas                          |
  04 | prod_bronze.edw_presentation       |dim_sucusal                          |
  05 | prod_bronze.edw_presentation       |dim_compania                         |
  06 | prod_bronze.edw_presentation       |dim_producto                         |
  07 | prod_bronze.edw_presentation       |dim_oficial                          |
  08 | hive_metastore.ventas_individuos   |ipc                                  |
  09 | hive_metastore.ventas_individuos   |dim_puesto_venta                     |
  10 | dev_gold_projects.galicia_broker   |polizas_gold                         | 
  11 | dev_gold_projects.galicia_broker   |personas_gold                        |  


━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
HISTORICAL VERSIONS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  Version | Date       | Author            | Change
  --------|------------|-------------------|---------------------------------------------------------
  01      | 2026-07-01 | Emiliano Rigueiro | Query creation.
  02      | 2026-07-20 | Emiliano Rigueiro | Se excluyen los codigos de Integral de Comercio de todos los canales a excepcion de Telemarketing (linea 138 en adelante) -- (definido por Ale Cordoba y Adriel Gimenez)
  03      | 2026-08-25 | Emiliano Rigueiro | Se creo el flg_alta_baja para identificar las polizas con alta y baja dentro del mismo mes para todos los canales (linea 492) -- (Adriel Gimenez)
  04      | 2026-08-27 | Emiliano Rigueiro | Se agrego el productgo 110 "Saluid" (linea 132) -- (Euge)
  05      | 2026-09-02 | Emiliano Rigueiro | Se reemplazo AP Modular por AP Senior como descripción (linea 105) - Tambien se realizo la modificación correspondiente en el presupuesto -- (Adriel G.)
  06      | 2026-09-08 | Emiliano Rigueiro | Modificacion sobre "Upgrade" para que este por fuera de Telemarketing (linea 356) - Tambien se realizo la modificación correspondiente en el presupuesto -- (Adriel G.)
  07      | 2026-09-28 | Emiliano Rigueiro | Se modifica la forma en la que se construye la dimensiones puesto_venta, utilizando la nueva tabla dim_puesto_venta que contiene las clasificaciones historificadas. -- (Emiliano R.)
  08      | 2026-10-26 | Emiliano Rigueiro | Inclucion del dato de certificado para los movimientos de Upgrade (se coninuan manteniendo sin numero de poliza ya que no suman en cantidad solo facturaion). -- (Emiliano R.)
  09      | 2026-10-26 | Emiliano Rigueiro | Normalizacion del campo solicitud_contro para todas la fuentes. -- (Emiliano R.)
  10      | 2026-10-30 | Emiliano Rigueiro | Nueva condicion para filtrara movimientos duplicados en la seccion de Upgrade (solo 2 casos) -- (Linea:379) -- (Emiliano R.)
  11      | 2026-10-30 | Emiliano Rigueiro | Incorporacion de nuevas dimensiones:  modulo, tipo_propietario, clase_propietario -- (Linea:488) -- (Ale Cordoba)
  12      | 2026-11-04 | Emiliano Rigueiro | Incorporacion del campo motivo de anulacion -- (Adri G.)
  13      | 2026-11-11 | Emiliano Rigueiro | Incorporación del dato de documento -- (Ale. Cordoba)
  14      | 2026-11-27 | Emiliano Rigueiro | Se realiza vuelve atras en la implementacion de la tabla dimensional para la construccion de puesto_venta para acelerar desarrollo -- (Emiliano R.)
  15      | 2026-11-27 | Emiliano Rigueiro | Nueva regla dentro de la logica con la que se define puesto_venta sobre el producto 2050 en funcion del plan -- (Ale Cordoba)
  16      | 2026-11-30 | Emiliano Rigueiro | Se agrega el producto de desempleo codigo 3201 -- (Ale Cordoba)
  17      | 2026-12-02 | Emiliano Rigueiro | Unficiacion con Delfos para traer los movimientos de Upgrade tanto para Nx-Agentes de Seguro como para Banca-Telemarketing -- (Ale Cordoba)
  18      | 2026-12-02 | Emiliano Rigueiro | Se modifica la clasificación de Agentes de Seguro y Telemarketing -- (Eugenia Castro)
  19      | 2026-12-16 | Emiliano Rigueiro | Incorporacion del negocio MOTORS proveniente de Prodigal -- Linea 720-- (Adriel Gimenez)
  20      | 2026-12-16 | Emiliano Rigueiro | Incorporacion de campo de auditoria con fecha y hora de ultima actualización -- Linea 720-- (Emiliano R.)
  21      | 2026-12-22 | Emiliano Rigueiro | Agregamos MCLujan dentro de Naranja Autogestion (Emiliano R.)

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
TRANSFORMATION ARCHITECTURE
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

[Step 1] → Construcción de la base inicial de ventas
  * Se obtiene el universo de ventas desde la tabla de certificados, incorporando información de emisión y premios.
  * Se consideran movimientos desde diciembre de 2023, exclusivamente de Banco Galicia y Naranja X.
  * Se excluyen los traspasos de pólizas entre sistemas CORE y los productos con código 1.

[Step 2] → Enriquecimiento con información de clientes
  * Se incorpora información de la tabla de personas, utilizando el registro más actualizado de cada cliente.
  * Se agregan datos como documento, edad, género, ciudad y provincia.

[Step 3] → Incorporación de información adicional de productos
  * Se integran datos provenientes de VT7.
  * Se incorporan los atributos de módulo, tipo de propietario y plan asociados a cada póliza.

[Step 4] → Clasificación de canales comerciales
  * Se construye el campo puesto_venta mediante reglas específicas para Banco Galicia y Naranja X.
  * Las ventas se clasifican en Agentes de Seguro, Telemarketing, Autogestión y Sucursales.
  * Se aplican ajustes particulares para determinados productos y planes comerciales.

[Step 5] → Depuración de la base inicial
  * Se selecciona un registro por solicitud mediante un ranking.
  * Se excluyen registros con premio igual a cero y productos sin identificar.
  * Se calcula el premio ajustado por participación de coaseguro.

[Step 6] → Incorporación de ventas de Auto y Moto de Naranja X
  * Se agrega el universo de ventas de Motor de Naranja X desde una fuente complementaria.
  * Estas operaciones se asignan al canal Sucursales y contribuyen tanto a las cantidades de pólizas como a la facturación.

[Step 7] → Incorporación movimientos de upgrades
  * Se identifican movimientos de upgrade a partir de la diferencia positiva entre el premio actual y el anterior.
  * Se clasifican entre Agentes de Seguro y Telemarketing según la campaña comercial.
  * Estos movimientos se incorporan únicamente a nivel de facturación, sin incrementar las cantidades de pólizas.

[Step 8] → Consolidación de los universos
  * Se unifican las ventas de la base inicial, las ventas de Motor de Naranja X y los upgrades.
  * Se estandarizan los campos para construir una única base de información comercial.

[Step 9] → Identificación de altas y bajas tempranas
 * Se genera un indicador que identifica las pólizas emitidas y dadas de baja dentro del mismo mes.

[Step 10] → Homologación monetaria
  * Se incorpora la tabla de IPC para calcular el premio en moneda homogénea.  
  * Se identifica si el índice utilizado corresponde a un valor real o proyectado.
  * Esto permite analizar la evolución de la facturación eliminando el efecto de la inflación.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
TECHNICAL NOTES
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  • Se parte de certificados y emisiones filtrando transpaso NO, con premio disitnto a $0 y tomando solo la ultima solicitud, para Naranja y BGBA.
  • La parte de Auto y Moto de Narnja se obtiene de otra fuentes (No certificados) e impacto tanto en cantidades como facturacion para el Canal Sucursal.
  • Los Canales tanto para Naranja como para BGBA se contruyen partiendo exclusivamente del punto de venta.Para integral de comercio (cod: 5010 y 5000) se excluyen en Naranja para: Agentes de seguro y Autogestion; Y en Banco Galicia para: Agentes de seguro, Autogestion y Sucusales. Para construir el puesto de venta se utiliza el cruce con la tabla dim_puesto_venta que registra las clasificaciones y las historifica (SCD type 2).
  • Para identificar los upgrades se utiliza informacion de campañas (CVT) proveniente de Engage.
  • Al finalizar el proeso se realia la unificacion con la tabla de IPC para contruir la facturacion en moneda homogenea.

*/


-- STEP 1: Filter active customers from the last 12 months
WITH active_customers AS (
    SELECT
        customer_id,
        MAX(transaction_date) AS last_purchase_date,
        COUNT(*) AS total_transactions
    FROM prod_bronze.sales.transactions
    WHERE transaction_date >= DATEADD(MONTH, -12, CURRENT_DATE)
    GROUP BY customer_id
),

-- STEP 2: Calculate inactivity days and flag churn candidates
churn_flags AS (
    SELECT
        c.customer_id,
        c.customer_name,
        c.segment,
        ac.last_purchase_date,
        ac.total_transactions,
        DATEDIFF(DAY, ac.last_purchase_date, CURRENT_DATE) AS days_inactive,
        CASE
            WHEN DATEDIFF(DAY, ac.last_purchase_date, CURRENT_DATE) > 45 THEN 'High Risk'
            WHEN DATEDIFF(DAY, ac.last_purchase_date, CURRENT_DATE) > 30 THEN 'Medium Risk'
            ELSE 'Low Risk'
        END AS churn_risk
    FROM prod_bronze.crm.customers c
    INNER JOIN active_customers ac ON c.customer_id = ac.customer_id
),

-- STEP 3: Exclude customers already contacted in active campaigns
filtered_churn AS (
    SELECT cf.*
    FROM churn_flags cf
    LEFT JOIN prod_gold.marketing.campaign_history ch
        ON cf.customer_id = ch.customer_id
        AND ch.campaign_status = 'active' -- NT: Only exclude customers in currently active campaigns, not historical ones
    WHERE ch.customer_id IS NULL
      AND cf.churn_risk IN ('High Risk', 'Medium Risk')
),

-- STEP 4: Enrich with product category of last purchase
enriched AS (
    SELECT
        fc.*,
        p.category AS last_product_category
    FROM filtered_churn fc
    LEFT JOIN prod_bronze.sales.transactions t
        ON fc.customer_id = t.customer_id
        AND t.transaction_date = fc.last_purchase_date -- NT: Join on last purchase date to get the most recent product category
    LEFT JOIN prod_silver.product.catalog p
        ON t.product_id = p.product_id
)

-- STEP 5: Final output - churn candidates table
SELECT
    customer_id,
    customer_name,
    segment,
    last_purchase_date,
    days_inactive,
    churn_risk,
    last_product_category,
    CURRENT_TIMESTAMP AS load_timestamp
FROM enriched;

-- STEP 6: Aggregated summary by category and segment
SELECT
    last_product_category,
    segment,
    churn_risk,
    COUNT(*) AS total_customers,
    ROUND(AVG(days_inactive), 1) AS avg_days_inactive
FROM enriched
GROUP BY last_product_category, segment, churn_risk
ORDER BY total_customers DESC;