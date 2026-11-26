{% macro apply_pii_mask(relation, columns) %}
    {#
      Adapter-neutral placeholder hook.
      Replace the body with your warehouse-specific implementation.
      For Snowflake, grant APPLY MASKING POLICY and issue ALTER TABLE ... MODIFY COLUMN ...
    #}
    {% if execute %}
        {{ log('PII masking requested for ' ~ relation ~ ' columns: ' ~ (columns | join(', ')), info=True) }}
    {% endif %}
{% endmacro %}
