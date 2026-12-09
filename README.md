# next_visit_fan_out

Application to poll next visit events from kafka, fan out/duplicate the message, and publish to a redis stream for KEDA-based Prompt Processing.

## Tests

```
pip install -r tests/requirements.txt
pytest
```
