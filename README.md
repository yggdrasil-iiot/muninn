[![CI](https://github.com/yggdrasil-iiot/muninn/actions/workflows/ci.yml/badge.svg)](https://github.com/yggdrasil-iiot/muninn/actions/workflows/ci.yml)

Muninn — Yggdrasil IIoT 거버넌스 포트폴리오의 노스바운드(northbound) **피더(feeder)**: *거버넌스를 거친* 설비 정의를 받아 발행할 바이트가 거버넌스를 통과한 바이트와 같음을 증명하고, 주기마다 읽은 OPC-UA 인스턴스 데이터를 Sparkplug B / MQTT UNS로 스트리밍한다. 나머지 구성요소와는 공개된 데이터/와이어 계약만으로 연동되는 별도 앱이며, **공유 코드는 전혀 없다**(자체 값 타입, 자체 SHA-256/manifest).

## 거버넌스 축에서의 역할

```
Mimir (model) ──▶ Bifrost (govern) ──▶ Muninn (feed the UNS)
```

Mimir (Mímir)가 기준 UDT 정의를 도출하고 Bifrost 게이트가 이를 통과시켜 출처 정보(provenance)와 함께 발행하면, **Muninn**은 다음 순서로 동작한다.

1. 거버넌스를 거친 정의의 **출처를 검증한다** — 레지스트리 원시 바이트의 SHA-256을 다시 계산해 같은 디렉터리의 `manifest.json`과 비교하며, 일치하지 않으면 **birth를 거부한다**. 발행물에 Bifrost의 발행자 증명 `manifest.dsse.json`이 있으면 이 파일도 함께 검사하고, 검증에 실패하면 birth를 거부한다. 서명은 `<registryDir>/identity/authorized-keys.jsonl`에 그 발행자로 등록된 키로 검증되어야 하며, 서명 대상은 실제로 읽은 두 파일이어야 한다. 또한 `<registryDir>/identity/activation-policy.json`이 그 발행자에게 매니페스트의 kind와 ref에서 대상 `recipe-publication`의 `publish` 권한을 여전히 부여하고 있어야 하며, 권한이나 정책 파일이 없거나 정책의 `default`가 `"deny"`가 아니면 birth를 거부한다. `--allow-unsigned-recipe`를 지정하지 않으면 `manifest.dsse.json`이 없는 발행물도 거부한다. 세 파일은 각각 한 번만 읽으며, 그 바이트를 그대로 해시하고 검증해 birth한다(검증 대상과 birth 대상이 달라지는 일을 막는다). 출처와 증명 검증을 통과한 발행물이라도 UDT 정의가 아니면(예: setpoint 레시피, `kind` 필드가 있는 문서, `templateRef`·`version`이 요청한 ref·버전과 다른 문서) 거부 사유를 출력하고 birth를 거부하며, 아무것도 발행하거나 기록하지 않는다.
2. 검증된 정의가 **바이트 단위 그대로** 들어간 `governed_definition` `Bytes` 메트릭을 포함해 Sparkplug B **NBIRTH**를 발행한다(손실이 발생하는 Tahu UDT Template은 바이트가 일치하지 않는다).
3. OPC-UA로 읽은 실시간 `Line1/Mixer1.*` 샘플마다 거버넌스를 거친 정의(멤버 이름 + 타입)와 대조해 **송출 검증(egress-validate)**을 하고, 규격에 맞지 않는 메트릭은 **NDATA**를 발행하기 전에 **버린다**.

## 빌드

```bash
mvn install        # Java 17; shades an executable target/muninn.jar
mvn -f confirm/pom.xml package   # confirm/target/muninn-confirm.jar, only for --confirm
```

## 실행

```bash
# Feed: provenance-verify -> NBIRTH -> sample OPC-UA instance -> egress-validate -> NDATA
java -jar target/muninn.jar feed <registryDir> <ref> <version> <opcEndpoint> <nsUri> \
     <instanceNodeIdent> <mqttUrl> <group> <edge> [--inject-bogus <member>] \
     [--hierarchy <mappingsDir> <stream> <equipmentInstanceId>] \
     [--hierarchy-floor <file>] \
     [--session <periodMs> [--max-cycles N] [--primary-host <hostId>] [--registry-outage-limit <duration>]] \
     [--require-attestation] \
     [--allow-unsigned-recipe] [--allow-unsigned-hierarchy]

# Observe (gate harness): capture NBIRTH bytes + NDATA/DDATA member names (+ optional name=value)
java -jar target/muninn.jar observe <mqttUrl> <group> <birthOutFile> <ndataOutFile> \
     [--expect-ndata N] [--timeout-ms M] [--ndata-values <file>]

# Host (gate harness): primary host state and rebirth control
java -jar target/muninn.jar host <mqttUrl> state <hostId> <online> <timestamp>
java -jar target/muninn.jar host <mqttUrl> rebirth <group> <edge>
```

`feed`는 플래그를 따로 주지 않아도 `manifest.dsse.json`이 없는 미서명 레시피 발행물을 거부하고, `--hierarchy`를 함께 주면 승인 증명이나 head 증명이 없는 미서명 계층 릴리스도 거부한다. 거부할 때는 MQTT나 OPC-UA에 연결하기 전에 종료 코드 1로 종료한다. `--allow-unsigned-recipe`는 미서명 레시피 발행물을 콘텐츠 해시 검증만으로 허용하고, `--allow-unsigned-hierarchy`는 미서명 계층 릴리스를 릴리스 해시 체인 검증만으로 허용한다. 한쪽 허용 플래그를 주어도 다른 쪽의 증명 요구는 그대로 남는다. `--require-attestation`은 이미 기본 동작이므로 단독으로 지정해도 달라지는 점은 없지만, 기존 호출 측이 실패하지 않도록 계속 받아들인다. 허용 플래그와 함께 쓰면 그 플래그가 허용하는 입력은 여전히 받아들인다. 증명 파일이 있으면 항상 검증하며, 허용 플래그는 파일이 없을 때 어떻게 처리할지만 정한다. Muninn은 시작할 때 서명이 검증되면 "attested by <publisher>"를, 미서명 발행물이면 서명이 없어 콘텐츠 해시만 확인했다는 메시지를 출력한다. `--session` 모드에서는 실행 중에도 같은 검증을 되풀이하며, 자세한 규칙은 "실행 중 재검증" 절에 있다.

`--max-cycles`와 `--primary-host`는 `--session`과 함께 지정할 때만 받아들인다(그 외에는 종료 코드 2).

`observe`는 수신한 메시지마다 `[OBSERVE] <type> seq=<n> bdSeq=<n>` 형식으로 한 줄씩 출력하며, 페이로드에 없는 필드는 생략한다.

`host state`는 호스트의 STATE JSON `{"online":..,"timestamp":..}`을 `spBv1.0/STATE/<hostId>`에 발행한다(QoS 1, retained). `host rebirth`는 `Node Control/Rebirth = true`를 포함한 NCMD를 발행한다.

종료 코드: `0` 정상 · `1` 거버넌스 거부(출처 불일치나 발행자 증명 실패, 검증에 실패한 계층 구조, 또는 실행 중 재검증에서 끝난 세션) · `2` 사용법 오류/에러.

## UNS용 ISA-95 위치

선택 기능이다. `--hierarchy`가 없으면 피드는 기존과 바이트 단위로 동일하다. 에지 노드에서 NBIRTH 다음에 NDATA를 발행한다.

`--hierarchy <mappingsDir> <stream> <equipmentInstanceId>`를 지정하면 Muninn은 Bifrost가 발행한 매핑 릴리스에서 ISA-95 설비 계층(Tyr/Bifrost 계약 2.23.0, `equipment-hierarchy`)을 읽고, 설비를 Sparkplug B 디바이스로 발행한다. NBIRTH는 변하지 않으며(동일한 `governed_definition` 바이트), 이어서 송출 검증을 통과한 동일한 멤버를 포함해 `spBv1.0/<group>/{DBIRTH,DDATA}/<edge>/<device>`에 DBIRTH(seq 1)와 DDATA(seq 2)를 발행한다.

디바이스 ID는 계층 루트부터 인스턴스까지의 `equipmentInstanceId`를 `:`로 연결한 값이다(예: `synthetic-site:record-line-a`). UMH의 Sparkplug B 입력이 위치 경로로 해석하는 형식이다(UMH의 "Modified Parris Method"에서는 디바이스 ID의 콜론이 `location_path`의 점으로 바뀌어 위 예시는 `synthetic-site.record-line-a`가 된다). Muninn의 메트릭 이름(`Rpm`, `Temp`, ...)에는 구분자가 없으므로 UMH는 이를 가상 경로 없는 태그 이름으로 읽는다.

Muninn은 공개된 규약만 따르며 UMH 코드나 의존성은 없다(UMH의 README에는 Apache-2.0이라 적혀 있지만 2025-12 Community/Enterprise 라이선스 문서의 내용은 달라 형식만 채택했다).

검증 체인은 Bifrost 외부의 모든 소비자가 릴리스를 검증하는 방식과 같으며, 각 단계는 원시 바이트 SHA-256으로 검증한다. `heads/<stream>.json`에는 `releases/<id>/<version>/release.json`과 그 다이제스트가 적혀 있고, `release.json`에는 각 페이로드 파일과 다이제스트 목록이 들어 있으며, 페이로드의 `proposal.json`에는 단일 `equipment-hierarchy` 파일 이름이 적혀 있다. Bifrost 코드 없이 Muninn 자체 리더로 읽는다.

해시 체인 다음에는 Bifrost가 매핑 릴리스에 남기는 두 가지 증명도 파일이 있으면 Muninn 자체 코드로 함께 검사한다. `<mappingsDir>` 아래의 승인 증명 `attestations/<approvalId>.dsse.json`에서는 승인 영수증의 `proposedBy`와 `approvedBy`가 `identity/authorized-keys.jsonl`에 등록된 서로 다른 두 키로 서명했는지, 서명된 statement의 predicate가 `release.json`의 승인 영수증과 같은지, 서명 대상이 `release.json`의 `files[]` 목록과 같은지 확인한다. head 증명 `head-attestations/<stream>.dsse.json`에서는 `publishedBy`와 `approvedBy`가 등록된 서로 다른 두 키로 서명했는지, head 버전 체인과 승인 ID가 일치하는지, 서명 대상이 head 파일과 그 파일이 가리키는 `release.json`인지, `identity/activation-policy.json`이 대상 `mapping-publication`, kind `mapping-release`, 요청한 스트림 ref의 `publish`와 `approve` 권한을 두 주체에게 여전히 부여하는지, 검증 측 시각이 `expires` 이전이며 `signedAt`보다 24시간을 넘어 뒤처지지 않았는지 확인한다. 키 목록과 정책 파일은 `<mappingsDir>`의 상위 디렉터리인 레지스트리 루트에서 읽으며, `streamId`가 요청한 스트림과 다른 릴리스도 거부한다. 증명이 있는데 검증에 실패하면 MQTT나 OPC-UA에 연결하기 전에 종료 코드 1로 중단한다. 기본으로 승인 증명이나 head 증명이 없는 경우도 거부하며, `--allow-unsigned-hierarchy`를 지정해야 미서명 head를 해시 체인 검증만으로 허용한다. `--allow-unsigned-hierarchy`는 이 계층 증명 요구만 풀고 레시피 증명 요구는 그대로 둔다.

`--hierarchy-floor <file>`을 지정하면 레지스트리 밖에 둔 파일에 스트림별로 이 Muninn이 신뢰한 최고 head 버전과 그 head 파일의 SHA-256을 기록한다. 기록된 값보다 낮은 head 버전, 같은 버전이지만 바이트가 다른 head 파일, 서명된 head를 한 번이라도 확인한 스트림의 미서명 head는 모두 거부하며, 더 높은 버전은 나머지 검사를 모두 통과한 뒤에 기록한다. 이 파일이 없으면 서명이 유효하고 만료되지 않은 채 이전 버전으로 되돌아간 head도 통과한다(Bifrost는 자체 앵커로 이를 걸러 내지만 Muninn은 그 앵커를 읽지 않는다). 시작할 때 Muninn은 승인과 head의 증명 여부, head 버전, 두 서명자와 만료 시각을 출력하며, 미서명 head이면 해시 체인만 확인했다고 알린다. `--session` 모드에서는 실행 중 재검증 때마다 같은 검사를 되풀이한다.

실행 중인 Muninn은 자신이 읽거나 쓴 최고 버전을 기억한다. 실행 중에 `--hierarchy-floor` 파일이 없어지거나 손상되거나 쓸 수 없으면 "읽지 못함"으로 처리하고 새 head를 쓰지 않는다. 프로세스가 꺼져 있을 때 이 파일을 지우면 새 설치와 구별하지 못한다. 그래서 이 파일은 지우지 말고 백업해야 한다. 여러 Muninn이 `--hierarchy-floor` 파일 하나를 함께 써도 된다. 기록할 때는 옆에 `.lock` 파일을 만들어 잠근다. `.lock` 파일을 쓸 수 없거나 다른 프로세스가 2초 넘게 잠그고 있으면 읽지 못함으로 처리한다. 이때 새 head는 쓰지 않고, 시작할 때라면 시작을 거부한다.

Muninn은 다음 경우 MQTT나 OPC-UA에 연결하기 전에 **거부한다**(종료 코드 1). 다이제스트 불일치, 파일 누락 또는 목록 미등재, 릴리스에 계층이 없거나 여러 개인 경우, 문서가 `equipment-hierarchy` 2.23.0이 아닌 경우, 계층에 인스턴스가 없는 경우, 상위 노드 누락, 순환 구조, 깊이 64를 초과하는 경로, 매핑 디렉터리 밖으로 벗어나는 stream 또는 head 세그먼트, ID에 `/`(Sparkplug 토픽 토큰이 될 수 없음)·`.`(UMH가 추가 계층으로 해석함)·`:`·`+`·`#`가 포함된 경우다. 계약의 ID 패턴에서는 `/`와 `.`이 허용되므로, Muninn은 이런 ID를 고쳐 쓰지 않고 거부한다.

## 지속 Sparkplug 세션

`--session <periodMs>`를 지정하면 피드가 지속 Sparkplug B 3.0 에지 노드 세션으로 동작한다. `--session`이 없으면 단발 실행(one-shot)으로 유지된다(Bifrost 게이트가 이 방식을 사용한다).

단발 피더와 똑같이, MQTT나 OPC-UA에 연결하기 전에 거버넌스 입력을 한 번 검증한다. 거부되면 연결 전에 종료 코드 1로 끝난다.

모든 MQTT CONNECT는 클라이언트 ID `muninn-edge-<edge>`를 쓰는 클린 세션이며, Int64 `bdSeq` 메트릭이 들어간 NDEATH Will(QoS 1, retained 아님)을 포함한다. NBIRTH에도 같은 `bdSeq`가 들어간다. 다음 CONNECT에서는 `bdSeq`가 1 증가하며, 255 다음에는 0으로 돌아간다.

`--session`을 켜면 마지막 `bdSeq`를 디스크에 저장하므로, 프로세스를 다시 시작해도 `bdSeq`가 0으로 돌아가지 않고 이어진다. 소켓을 열지 못했거나 TLS 핸드셰이크에 실패해 CONNECT를 보내지 못한 시도는 `bdSeq`를 쓰지 않는다. 접속 결과를 모르는 채 프로세스가 끝나면 CONNECT를 보낸 것으로 센다. 저장 위치는 `--session-store <dir>`이 최우선이며, 없으면 `--store` 디렉터리 아래의 `session`을 쓴다. 둘 다 없으면 홈 디렉터리의 `.muninn/sessions/` 아래에 group과 edge마다 하나씩 둔다.

저장 위치 하나는 Muninn 프로세스 하나만 쓴다. 같은 위치로 두 번째 프로세스를 시작하면 종료 코드 2로 끝난다. 저장소가 없거나 다시 읽어도 읽을 수 없으면 경보를 내고 새로 시작하며, 없으면 새로 만든다. 읽지 못해 새로 시작하면 `bdSeq`가 겹칠 수 있다. 저장소에 쓸 수 없는 동안에는 경보를 내고 메모리의 번호로 계속한다. 그동안 다시 시작하면 `bdSeq`가 겹칠 수 있다. Windows를 제외한 시스템에서는 디렉터리 동기화(fsync)를 지원하지 않는 파일시스템을 쓸 수 없는 저장소로 다루므로 저장 위치로 쓰지 않는다. Windows에는 디렉터리 동기화가 없으므로 Muninn은 이를 건너뛰고 파일 자체만 동기화한다. 저장소에는 기록을 번갈아 쓰는 자리가 두 개 있다. 한 자리만 깨지거나 비거나 읽을 수 없으면 경보를 내고 `bdSeq` 하나를 건너뛴다. 저장소에 문제가 있어도 수집은 멈추지 않는다.

저장소는 옛 사본으로 복원하지 않는다. 복원하면 번호가 겹칠 수 있다. 새로 시작하려면 저장소를 지워 초기화한다. 이 저장소를 모르는 옛 버전의 Muninn으로 되돌리면 `bdSeq`가 이미 쓴 값부터 다시 나올 수 있다.

`--session`을 지정하면 기본으로 NDEATH를 뺀 모든 메시지의 첫 메트릭에 `birth_stream`과 `birth_seq` 속성이 들어간다. 이 속성은 메시지가 어느 NBIRTH에 속하는지 알려 주며, 규칙은 `docs/contracts/q-wire-session.md`에 있다. `--no-birth-number`로 이 기능을 끌 수 있으며, 되돌리기 위한 옵션이다. `--birth-number`는 계속 받지만 아무것도 바꾸지 않는다. 두 옵션을 함께 주면 사용 오류(종료 코드 2)가 난다. 두 옵션 모두 `--session`이 필요하다. `--session` 없는 단발 실행에서는 birth 번호를 보내지 않는다. birth 번호는 디스크에 저장된 것을 확인한 뒤에 NBIRTH로 나간다. 디스크에 쓰지 못하면 새 스트림을 만들고, 그 스트림과 번호를 메모리에 둔다. 이때는 디스크 확인 없이 NBIRTH가 나간다. 쓰기가 다시 되면 그 스트림을 저장한다. 저장소를 읽고 쓸 수 있는 한 번호를 끄고 실행한 세션도 저장된 번호를 유지하므로, 다시 켜면 같은 스트림에서 더 큰 번호로 이어지고, 그렇지 않으면 앞에서 설명한 대로 새 스트림이 시작된다. JSON 브리지가 birth 번호를 요구하는 엣지는 계약의 "Rollout order"에 따라 이 기능을 끄면 안 된다. birth 번호가 기본으로 켜져 있으므로, 세션은 기본으로 메트릭이 없는 메시지는 보내지 않고, 멤버가 없는 정의는 거부한다. `--hierarchy`를 쓸 때 birth 시점에 읽은 값 중 정의와 일치하는 값이 없으면 birth를 보내지 않는다. 이때 `--reconnect`가 없는 세션은 오류로 종료되고, `--reconnect`가 있는 세션은 연결을 끊고 다시 시도한다. 이전 버전의 Muninn은 `--no-birth-number`를 알지 못하므로, 이전 버전으로 되돌릴 때는 이 옵션을 제거한다. `DDEATH`와 Muninn이 스스로 보내는 birth는 아직 구현되지 않았다.

NBIRTH의 `seq`는 0이며, `bdSeq`, 단발 실행과 바이트 단위로 같은 `governed_definition` 메트릭, `Node Control/Rebirth = false`가 포함된다. `--hierarchy`가 있으면 이어서 DBIRTH가 발행된다. 이후 모든 메시지에서는 `seq`가 1씩 증가하며, 255 다음에는 0으로 돌아간다. NDEATH에는 `seq`가 없다.

세션은 `periodMs`마다 OPC-UA 인스턴스를 샘플링하고, 단발 실행과 같은 방식으로 샘플을 송출 검증한 뒤 NDATA(`--hierarchy`가 있으면 DDATA)를 발행한다.

`Node Control/Rebirth = true`가 들어간 NCMD를 받으면 세션은 마지막으로 검증한 정의로 완전한 NBIRTH(`seq` 0, 같은 `bdSeq`)와 DBIRTH를 발행한다. 요청을 받은 뒤 그 birth 전에는 데이터도 재전송도 새로 보내지 않는다. 기다리던 요청이 여러 개면 birth 한 번으로 답한다. 요청이 온 순간 읽고 있던 표본은 `--reconnect`에서는 birth 뒤에 재전송으로 보낸다. `--reconnect`가 없는 세션에서는 보내지 않는다. `--store` 없이 쓰면 Rebirth 요청 때문에 미룬 표본은 birth 전에 연결이 끊기거나 그 birth에서 정의가 바뀔 때 버려진다. 첫 birth 이전의 rebirth 요청은 무시한다. 그 밖의 모든 NCMD 메트릭과 모든 DCMD는 무시한다. Muninn은 설비 데이터를 읽기만 할 뿐 결코 쓰지 않는다.

### 실행 중 재검증

세션은 새로 접속할 때마다, 그리고 60초마다 레지스트리를 다시 검증한다. 검증은 별도 스레드에서 하므로 수집을 멈추지 않는다. birth와 rebirth는 마지막으로 검증한 정의를 쓴다. 새 연결에서는 birth를 보내기 전에 검증 결과를 최대 5초 기다린다. 새 연결 때 검증이나 확인이 이미 진행 중이거나 거부 뒤 5초 재확인이 예약되어 있으면 그 결과를 쓴다. 예약된 재확인은 앞당기지 않는다. 불일치가 나오면 풀리거나 확정될 때까지 birth를 보내지 않는다. 불일치 뒤 재확인에서 5초 안에 답이 없어도 birth를 보내지 않고 결과를 기다린다. 불일치 뒤에 레지스트리를 읽지 못하면 연속 횟수는 0으로 돌아가지만, 새 연결의 birth는 불일치가 없다고 다시 확인할 때까지 보내지 않는다. 불일치 뒤 재확인이 멈춰 끝까지 답하지 않으면 새 연결의 birth도 나가지 않는다. `--registry-outage-limit`을 정해 두면 그 시간이 지난 뒤 종료 코드 1로 끝난다. 레지스트리 공유가 멈춰 있으면 다시 시작해도 첫 검증이 끝나지 않으므로 공유부터 복구해야 한다.

검증 결과는 세 가지다.

- **통과**: 새로 검증한 내용을 다음 birth부터 쓴다. 같은 버전인데 정의가 바뀌었으면 경보를 낸다. Muninn이 스스로 birth를 보내지는 않는다.
- **읽지 못함**: 파일이 없거나 읽기에 실패하거나 5초 안에 답이 없는 경우다. 키 파일, 정책 파일, 필수 증명 파일도 포함한다. 경보를 내고 마지막으로 검증한 정의로 계속한다. `--registry-outage-limit <duration>`으로 얼마나 계속할지 정한다. 시간은 처음 읽지 못한 때부터 센다. 검증에 성공하거나 증명 만료만 남고, 지금 쓰는 증명의 확인도 모두 읽혀야 끝난다. 기본값은 제한 없음이다.
- **불일치**: 읽었지만 다이제스트, 서명, 키, 권한, 형식, head 버전, 디바이스 가운데 하나가 맞지 않는 경우다. 레지스트리 파일 자리에 디렉터리나 파이프처럼 일반 파일이 아닌 것이 있으면 "읽지 못함"이 아니라 "불일치"로 본다. 경보를 내고 5초 뒤 다시 검증한다. 연속 세 번이면 NDEATH를 발행하고 종료 코드 1로 끝낸다. 레지스트리를 쓰는 도중에도 잠깐 이렇게 보일 수 있어서 세 번 확인한다.

파일을 지우는 것은 회수가 아니다. "읽지 못함"으로 처리되어 세션이 계속된다. 회수하려면 `authorized-keys.jsonl`에서 키를 빼거나 `activation-policy.json`에서 권한을 뺀다. 전체를 회수하려면 `authorized-keys.jsonl`을 빈 파일로 만들거나 정책을 `{"default":"deny","rules":[]}`로 바꾼다. 0바이트 정책 파일은 빈 권한 목록이 아니라 형식이 맞지 않는 파일이다. 권한을 회수한 뒤 세션이 끝나기까지 보통 약 70초 이내다(다음 검증까지 최대 60초, 확정까지 10초). 검증과 별도로 새 연결마다, 60초마다, 새 증명을 검증했을 때 키와 권한을 확인한다. 확인 대상은 지금 birth가 쓰는 증명과 새로 검증해 다음 birth부터 쓸 증명이며, 같은 증명이면 한 번만 확인한다. 새 증명을 검증해도 다음 birth까지는 지금 쓰는 증명도 유효해야 한다. birth가 새 증명으로 넘어가면 옛 증명은 더 확인하지 않는다. 키 파일과 정책 파일은 따로 확인하므로 한쪽을 읽지 못해도 다른 쪽으로 회수를 알아챈다. 키나 권한이 빠져 있으면 거부로 처리하고, 어느 확인이든 5초 간격으로 세 번 연속 거부되면 세션을 끝낸다. 돌아오지 않는 읽기는 확인마다 3개까지만 둔다. 세 번째 읽기도 5초 안에 답이 없으면 경보를 내고, 하나라도 돌아오면 바로 다시 읽는다.

서명 키나 서명자를 바꿀 때는 옛 키와 권한을 그대로 두고 새 키와 권한을 더한 뒤 새 키로 서명해 발행한다. Muninn 로그에 `other attestations verified`가 나올 때까지 기다린 뒤 Rebirth를 요청하고 `this birth goes over to the attestations verified last`가 나오는지 본다. 새로 연결하거나 다시 시작해도 새 증명으로 넘어간다. 모든 Muninn이 넘어간 뒤에 옛 키와 권한을 뺀다. 넘어가기 전에 옛 키나 권한을 빼면 회수로 처리된다. 세 번 거부될 때까지 넘어가지 않으면 세션은 NDEATH를 발행하고 종료 코드 1로 끝나며, 다시 시작하면 새 증명으로 시작한다. 급히 회수할 때는 기다리지 않고 바로 뺀다.

한 프로세스가 서명으로 검증한 것은 나중에 서명 없이 받아들이지 않는다. Bifrost가 발행 도중에 멈춰 head만 바뀌고 증명이 그대로인 경우도 있다. 이때 발행 일지가 그 head를 가리키면 검증은 "읽지 못함"으로 처리한다. 다만 head 파일은 Bifrost가 그 일지로 쓰는 내용과 바이트까지 같아야 한다. 공백이나 줄바꿈이 더해지면 이 경우로 보지 않고 "불일치"로 처리한다. 지금 쓰는 증명의 키와 권한은 따로 계속 확인하므로, 회수하면 이 상태에서도 세션이 끝난다. 경보에는 `mapping recover`를 실행하라고 적는다. head 증명의 만료 30일, 7일, 1일 전에 경보를 낸다. 실행 중에 head 증명이 만료되면 경보를 내고 계속 수집한다. 갱신할 때까지 보증이 끝난 설비 경로로 데이터가 나간다. 증명이 만료된 동안에는 바뀐 정의와 새 head도 쓰지 않는다. 증명 만료만 문제일 때는 `--registry-outage-limit`을 적용하지 않는다. 증명이 만료됐고 레지스트리도 읽지 못하면 적용한다. 만료된 증명으로는 새로 시작할 수 없다.

정의가 바뀐 birth에서는 옛 정의로 읽어 저장한 표본을 보낼 수 없다. 그 번호를 경보로 남긴다. 저장 기간 안에 옛 정의로 돌아오면 보낸다. 옛 정의로 읽은 표본이 저장소에 남아 있는 동안 다시 시작하면, 그 뒤에 이미 보낸 표본도 다시 보낸다.

`--primary-host <hostId>`를 지정하면 세션은 `spBv1.0/STATE/<hostId>`를 구독하고, 지정한 호스트의 STATE가 `online: true`가 될 때까지 birth를 발행하지 않는다. 타임스탬프가 마지막 `online: true`의 타임스탬프 이상인 STATE `online: false`를 받으면 세션은 NDEATH를 발행하고 연결을 끊은 뒤, 다음 `bdSeq`로 다시 연결해 호스트를 기다린다. 그보다 이전 타임스탬프의 `online: false`는 무시한다. `online: true`는 지금까지 받아들인 모든 STATE의 타임스탬프 가운데 가장 큰 값 이상일 때만 받아들인다. 늦게 도착한 옛 `online: false` 때문에 더 옛 `online: true`가 받아들여지는 일을 막기 위한 Muninn의 규칙이며 Sparkplug가 요구하는 비교보다 엄격하다. 다시 연결해도 이 값은 초기화하지 않는다.

`--max-cycles N`을 지정하면 샘플링 주기를 N번 마친 뒤 세션이 끝나고 종료 코드 0으로 종료한다. N은 birth 뒤에 돈 샘플링 주기 수다. `--no-birth-number`를 지정하지 않으면 메트릭이 없는 주기는 메시지를 보내지 않지만 N에는 들어간다. `--reconnect`에서는 N이 연결과 관계없이 값을 읽은 주기 수이고, 읽은 값이 없는 주기는 N에 들어가지 않는다. Ctrl-C(또는 모든 JVM 종료)로도 세션이 끝난다. 두 경우 모두 접속이 끝난 상태면 연결을 끊기 전에 NDEATH를 발행한다. 이를 거치지 않고 프로세스가 죽으면 브로커가 Will NDEATH를 발행한다.

단일 스레드가 모든 판단을 맡는다. MQTT 콜백과 종료 훅(shutdown hook)은 이벤트(rebirth, 호스트 상태, 연결 끊김, 중지)를 큐에 넣기만 하고, 세션 루프가 데이터 주기 사이에 이벤트를 꺼내 처리한다. rebirth나 호스트 오프라인 전환이 발행 작업 도중에 끼어드는 일은 없다.

### 재연결과 재전송 (--reconnect)

이 기능은 Q-wire v2 계약을 사용한다. 플래그를 지정하지 않으면 기존 동작은 바뀌지 않는다. 현재 값을 읽는 모든 소비자가 Q-wire v2 재전송 표시를 구분할 수 있을 때만 켜야 하며, 자세한 내용은 `docs/design/2026-12-24-reconnect-store-forward.md`에 있다.

- `--reconnect`: 끊겨도 샘플링을 계속하고 다시 연결하며 샘플 번호를 붙인다. `--session`과 `--hierarchy`가 필요하다.
- `--store <dir>`: 샘플을 디스크에 남기고 끊긴 동안의 샘플을 다시 보낸다. `--primary-host`, `--store-max-bytes`, `--store-max-age`가 필요하다.
- `--confirm`: 저장 확인 구성요소(`confirm/`)의 확인을 받아 저장되지 않은 샘플을 다시 보낸다.
- `--keepalive`, `--detect-margin`, `--replay-batch`, `--confirm-retry`: 값을 바꾼다.

### 체결 결과 (--joining-results)

시험용이다. 실제 체결 장비로 확인하지 않았다. 기본은 꺼져 있다. 계약은 초안인 `docs/contracts/q-wire-event-v2.md`다.

- `feed ... --session <ms> --reconnect --store <dir> --confirm --joining-results <구성 파일>`로 켠다. `--reconnect`, `--store`, `--confirm`이 빠지면 종료 코드 2로 끝난다. `<nsUri>`와 `<instanceNodeIdent>` 자리에는 `-`를 쓴다.
- 설비 멤버를 주기마다 읽지 않는다. 그래서 설비 수집과 다른 프로세스, 다른 에지 ID, 다른 저장 폴더로 실행한다.
- 결과를 디스크에 저장한 뒤 발행한다. 저장하지 못하면 그 뒤의 기록도 보내지 않는다. 쓸 수 없는 결과는 `rejected`로, 유실 신호는 `lost`로 남긴다.
- 묶음 결과 안에만 든 체결은 남지 않는다. 서버가 신호 없이 버린 결과도 드러나지 않는다.
- 수신 구성 파일의 예는 `docs/examples/joining-intake.json`에 있다. `scripts/joining_trial.py`는 공개 시뮬레이터로 하는 장애 시험이다.

## 샘플 품질과 타임스탬프

Muninn은 모든 인스턴스 멤버에서 값만 꺼내지 않고 OPC UA DataValue 전체를 보존한다. DBIRTH, NDATA, DDATA로 발행하는 모든 샘플 메트릭에는 요청한 소스·서버 타임스탬프와 함께 명시된 OPC UA 품질 메타데이터가 포함된다.

| 필드 | 타입 | 규칙 |
| :--- | :--- | :--- |
| `Quality` | Int32 | Sparkplug B 3.0 표준 속성(well-known property)이다. StatusCode 심각도가 Bad 또는 reserved면 0 (BAD), `Uncertain_LastUsableValue`면 500 (STALE), Good과 그 밖의 모든 Uncertain 코드면 192 (GOOD)다. 항상 포함된다. |
| `ua_statuscode` | UInt32 | 심각도, 하위 코드(sub-code), 플래그 비트를 모두 포함한 원시 32-bit StatusCode다. 항상 포함된다. |
| `ua_server_timestamp` | UInt64 | 에포크 밀리초(epoch milliseconds) 단위의 OPC UA 서버 타임스탬프다. 서버가 값을 반환하지 않으면 생략한다. |
| `timestamp` | UInt64 | 에포크 밀리초 단위의 OPC UA 소스 타임스탬프가 들어가는 메트릭 타임스탬프다. 서버가 값을 반환하지 않으면 생략하며, 전송 시각으로 채우지 않는다. |

정확한 상태 코드가 필요한 하위 소비자는 `ua_statuscode`를 읽어야 하며, `Quality`는 표준 Sparkplug 도구를 위한 손실 매핑 값이다. 페이로드 수준 타임스탬프는 기존대로 전송 시각을 반영한다.

## 인수 게이트

`scripts/run-muninn-gate.sh`는 HiveMQ CE 브로커(Docker), Bifrost sim의 OPC-UA 서버, Bifrost의 `gates` jar를 조합해 다음을 종단 간(end to end)으로 입증한다.
- 바이트 단위로 일치하는 NBIRTH
- 모든 멤버의 NDATA 도달
- 모든 멤버(Rpm, Temp, Running, Secret)가 Quality 192, ua_statuscode 0, 실시간 sim의 소스 타임스탬프 및 서버 타임스탬프를 포함해 도착
- 송출 검증이 잘못된 멤버를 버림
- 변조된 레지스트리 거부(종료 코드 1)
- Bifrost가 발행한 매핑 릴리스(Bifrost 자체 합성 플랜트로 `src/test/resources/bifrost-mappings`에 커밋됨)에 `--hierarchy`를 적용했을 때 NBIRTH는 바이트 단위로 동일하게 유지되고, 모든 멤버가 디바이스 `synthetic-site:record-line-a`의 DDATA로 도착
- 그 릴리스의 계층 파일 사본에서 1바이트를 바꾼 경우 거부(종료 코드 1)
- 게이트는 Bifrost의 `scripts/make-b2-fixtures.sh`가 만든 서명 시험 자료를 그 안의 `muninn/` 레지스트리까지 그대로 사용한다. 여기에는 `b2-publisher`가 서명한 UDT, `proposer`와 `approver`의 승인 증명과 head 증명이 붙은 계층 릴리스, 그리고 `head-v2`, `other-head`, 변조·폐기 변형이 들어 있다. 게이트는 개인 키를 보관하지 않고 서명도 하지 않는다. `feed`는 신뢰 플래그 없이 birth하고 두 증명을 모두 로그에 남긴다. Muninn은 `muninn/`의 변조·폐기 변형 다섯 종을 각각 고유한 사유로 거부한다.
- `M2-01`~`M2-03`: 기본 설정에서 미서명 레시피와 미서명 계층을 각각 거부한다. 저장된 `--hierarchy-floor`로 재시작한 뒤에는 이전 head뿐 아니라 같은 버전의 다른 head도 거부하며, 권한과 head를 복구한 새 세션에서만 데이터를 전송한다. 각 거부 사례에서는 거부 사유와 발행된 메시지가 0건인지 확인한다.
- `--require-attestation`을 지정했을 때 미서명 레시피 거부(종료 코드 1)
- 증명 플래그를 지정하지 않았을 때 미서명 레시피 거부(종료 코드 1)
- `--require-attestation --allow-unsigned-recipe`를 지정했을 때 미서명 레시피는 서명된 계층과 함께 주면 통과하고 미서명 계층과 함께 주면 거부(종료 코드 1)되어 두 플래그가 별개로 동작함을 확인

같은 브로커에서 `--session` 동작도 입증한다.
- `--max-cycles 4`: 레지스트리와 바이트 단위로 동일한 NBIRTH(seq 0, bdSeq 0), NDATA seq 1부터 4까지, 이어서 NDEATH bdSeq 0 후 종료 코드 0
- `host` 하위 명령으로 NCMD rebirth 전송: 같은 bdSeq의 바이트 일치 두 번째 NBIRTH(seq 0)가 발행되고 데이터 seq가 1부터 다시 시작
- 세션이 실행 중일 때 레지스트리 사본을 바꾼 경우: rebirth 요청에는 마지막으로 검증한 바이트로 두 번째 NBIRTH를 발행한다. "불일치"가 세 번 이어지면 bdSeq 0의 NDEATH를 발행하고 종료 코드 1로 끝난다.
- 서명 세션이 실행 중일 때 `publish` 권한을 제거한 경우: "불일치"가 세 번 이어지면 NDEATH를 발행하고 종료 코드 1로 끝난다. NBIRTH는 하나만 발행한다.
- 세션이 실행 중일 때 레지스트리 폴더를 옮긴 경우: 경보를 낸다. rebirth 요청에는 NBIRTH를 발행하고 데이터가 계속 이어진다. 폴더를 되돌리면 다시 검증을 통과한다.
- 세션 프로세스 강제 종료: 브로커가 Will NDEATH bdSeq 0 전달
- `--primary-host`: 호스트의 STATE가 online이 되기 전에는 birth 없음, 더 오래된 offline STATE 무시, offline 시 NDEATH 발행, 다시 online이 되면 bdSeq 1인 NBIRTH 발행
- `--primary-host`로 시작한 세션이 호스트의 STATE를 기다리는 도중 브로커 컨테이너 중지: 세션이 종료 코드 2로 끝나고 "broker connection lost" 로그 출력

실행에는 Docker, Java 17, Maven, Python 3, 비어 있는 호스트 포트 1883, Bifrost 체크아웃(`BIFROST_DIR`, 기본값 `../bifrost`)이 필요하다. 각 사례는 PASS/FAIL/BLOCKED 한 줄을 출력하며, 실행마다 `reports/<run-id>/` 아래에 `summary.json`과 `versions.json`을 남긴다. `.github/workflows/gate.yml`은 고정된 Bifrost 커밋을 기준으로 모든 풀 리퀘스트마다 이 게이트를 실행한다.

## 솔직한 범위

- **세션 수명 주기와 전달**: 단발 실행이 기본이며, `--session`으로 지속 에지 노드를 실행한다. `--reconnect`를 주지 않으면 브로커 연결이 끊긴 뒤 세션이 스스로 재연결하지 않는다. 브로커가 Will을 발행하고 프로세스는 종료 코드 2로 끝나며, 슈퍼바이저(systemd, 컨테이너 재시작 정책)가 다시 시작하면 재시작된 프로세스는 새 birth를 발행하는 새 세션이 된다. `--store`를 주지 않으면 store-and-forward도 없고, Primary Host가 오프라인인 동안에는 샘플링도 버퍼링도 하지 않는다. 매 주기 모든 데이터 메시지에는 규격에 맞는 멤버 전체가 들어간다(report-by-exception 없음).
- **송출 검증은 범위가 아니라 구조와 타입만 확인한다** — 공학 범위(engineering range)가 아니라 멤버 이름 + `MetricDataType`으로 걸러낸다(범위는 Bifrost spec 게이트에서 다루는 설계 시점 거버넌스 영역이다).
- **출처 검증 = 콘텐츠 해시 대조와 발행자 증명** — 기본으로 발행자 증명을 요구하며, `--allow-unsigned-recipe`로 허용한 미서명 발행물은 콘텐츠 해시만 대조하므로 누가 발행했는지가 아니라 발행 이후 무결성만 확인한다. 서명된 발행물은 등록된 어느 발행자가 그 바이트를 발행했는지까지 증명하며, Bifrost 정책(`<registryDir>/identity/activation-policy.json`)이 그 발행자에게 여전히 `publish` 권한을 부여하는지도 확인한다(권한을 제거하면 실행 중인 세션은 재검증에서 끝나고 새 시작은 거부된다). 다만 이 버전이 Bifrost 활성화 원장에서 활성화된 버전인지, 이전 버전으로 되돌아가는 것은 아닌지(Muninn은 명령줄에서 받은 버전을 그대로 공급한다)는 검사하지 않는다. Bifrost는 레시피(MasterSpec)만 활성화하고 Muninn이 birth하는 UDT 정의는 활성화할 수 없어, 이를 가리키는 원장 항목이 없기 때문이다. `--hierarchy` 릴리스 체인은 이제 Bifrost의 승인 증명과 head 증명을 검사하지만, 서명이 유효하고 만료되지 않은 채 이전 버전으로 되돌아간 head는 `--hierarchy-floor`를 지정해야 거부한다(Bifrost의 자체 앵커는 읽지 않는다).
- **주기 읽기** — Muninn은 설비 멤버를 주기마다 읽는다. 구독하지 않으므로 두 읽기 사이에 바뀌었다가 돌아온 값은 남지 않는다. 한 주기의 멤버를 하나씩 읽으므로 PLC의 서로 다른 스캔에서 온 값이 한 기록에 섞일 수 있다.
- **체결 결과** — 시험용 수신만 있다(`--joining-results`). 공개 시뮬레이터로만 시험했다. 실제 체결 장비로는 시험하지 않았다. `survey-joining <opcEndpoint> <seconds> <reportFile>`은 체결 서버가 보내는 이벤트를 세어 보고서로 쓰는 조사 명령이다. 두 기능 모두 메서드를 호출하거나 값을 쓰지 않는다. 조사 명령은 발행도 하지 않는다. `check-store <저장 폴더>`는 멈춘 프로세스의 저장 폴더에 미확인 기록이 남았는지 검사한다. 보고서에는 받은 결과의 예가 그대로 들어가므로 차체 번호 같은 식별자가 남는다.
- 단일 브로커 / 단일 에지 / 단일 인스턴스 / localhost.

## 의존성

Eclipse Milo 1.1.8 (OPC-UA 클라이언트) · Eclipse Tahu 1.0.14 (Sparkplug B) · Eclipse Paho v3 (MQTT) · Jackson 2.17 · Logback.

## 라이선스

[Apache License 2.0](LICENSE).
