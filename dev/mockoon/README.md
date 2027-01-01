Spline Gateway Mockoon Environment
===

Environment definition for Mockoon app mocking producer API.
It allows you to test the agent without any existing Spline server.

For automated real-Spark bundle checks, use the [E2E harness](../e2e/README.md);
it captures console lineage and does not require this mock.

### Instalation

https://mockoon.com/download/

### Usage

- Open the Mockoon app
- `Open enviroment` -> `enviroment.json`
- `Start server`

This will start the server on `localhost:8080` by default
Configure the dispatcher like this:

```
-Dspline.lineageDispatcher.http.producer.url=http://localhost:8080/producer
```

---

    Copyright 2022 ABSA Group Limited
    
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at
    
        http://www.apache.org/licenses/LICENSE-2.0
    
    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
