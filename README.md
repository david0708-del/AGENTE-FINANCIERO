# Agente Financiero Personal (IA + Databricks)

Asistente inteligente diseñado para la gestión de gastos personales, análisis de hábitos de ahorro y orientación educativa sobre alternativas de inversión, sin requerir conexión directa a cuentas bancarias.

## Objetivos del Proyecto
* **Control de gastos manual:** Registro de gastos diarios (incluyendo gastos hormiga) ingresados por el usuario sin exponer credenciales bancarias.
* **Reportes y optimización:** Cálculo exacto de balances, tasas de ahorro y sugerencias prácticas para reducir o sustituir gastos innecesarios.
* **Base de conocimiento financiero (RAG):** Consulta de principios de educación financiera extraídos de cartillas y guías especializadas.
* **Orientación de inversión:** Integración futura con APIs de mercado para identificar oportunidades de inversión sobre el excedente mensual.

## Arquitectura de Datos (Unity Catalog - `workspace.finanzas_agent`)

El proyecto sigue la arquitectura Medallón (**Bronce → Plata → Oro**) dentro de Databricks:

### 1. Rama de Conocimiento Financiero (Documentos)
* **Volumen (`dataset`):** Almacenamiento crudo de cartillas de educación financiera en PDF.
* **`bronze_docs_raw`:** Ingesta binaria de los documentos fuente.
* **`silver_docs_parsed`:** Extracción de estructura y conversión a Markdown limpio mediante `ai_parse_document` y `ai_query` (`databricks-gpt-oss-20b`).
* **`gold_docs_chunked`:** Fragmentación del contenido en *chunks* listos para recuperación semántica por el agente.

### 2. Rama Transaccional y Perfiles de Referencia
* **`bronze_gastos_usuarios`:** Simulación histórica de 6 meses de ingresos, gastos por categoría y ahorro para 6 perfiles económicos distintos (`U01` a `U06`).
* **`silver_gastos_metricas`:** Datos normalizados con métricas porcentuales de ahorro, gastos hormiga y endeudamiento.
* **`gold_perfiles_consolidados`:** Tabla consolidada de 6 meses con diagnóstico base para comparar el comportamiento del usuario.
* **`gastos_manuales_usuario`:** Tabla transaccional preparada para almacenar los registros ingresados desde la interfaz externa.

## Próximos Pasos
1. Implementación de herramientas (*Functions* `fx`) en Unity Catalog para registro de gastos, generación de reportes y consulta de mercado.
2. Creación y registro del agente en Databricks.
3. Despliegue de interfaz web amigable (Streamlit) conectada al agente.
