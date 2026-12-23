{# TEST ONLY. Deliberately broken: features may use sales from the 30 days after the cutoff. #}
{% macro visible_at_cutoff(line, moment) %}
  {{ line }}.invoice_ts < {{ moment }}.cutoff + interval 30 day
{% endmacro %}
