async function requestGemini(prompt, onText) {
    const response = await fetch("/api/gemini", {
        method: "POST",
        headers: {
            "Content-Type": "application/json",
            "Accept": "text/event-stream", // ⭐️ SSE 형식을 명시적으로 요청
        },
        body: JSON.stringify({ prompt }),
    });

    if (!response.ok) {
        const errorText = await response.text().catch(() => "");
        throw new Error(errorText || `서버 요청에 실패했습니다. HTTP ${response.status}`);
    }

    if (!response.body) {
        throw new Error("브라우저에서 스트리밍 응답을 읽을 수 없습니다.");
    }

    const reader = response.body.getReader();
    const decoder = new TextDecoder("utf-8");
    let buffer = "";

    const processEvent = (eventText) => {
        // ⭐️ 어떤 운영체제나 환경이든 줄바꿈(\r\n, \n)을 완벽하게 인식하도록 개선
        const data = eventText
            .split(/\r?\n/)
            .filter((line) => line.startsWith("data:"))
            .map((line) => line.slice(5).trimStart())
            .join("\n")
            .trim();

        if (!data || data === "[DONE]") return;

        try {
            const parsed = JSON.parse(data);
            const text = parsed.candidates?.[0]?.content?.parts?.map((part) => part.text || "").join("") || "";
            if (text) onText(text); // 글자가 올 때마다 화면에 출력
        } catch (error) {
            console.warn("SSE 데이터 파싱 실패:", data, error);
        }
    };

    try {
        while (true) {
            const { value, done } = await reader.read();
            if (done) break;

            buffer += decoder.decode(value, { stream: true });
            const events = buffer.split(/\r?\n\r?\n/);
            buffer = events.pop() || "";

            for (const eventText of events) {
                processEvent(eventText);
            }
        }
        
        // ⭐️ 마지막에 버퍼에 남은 찌꺼기 텍스트까지 영혼까지 끌어모아서 처리
        buffer += decoder.decode();
        if (buffer.trim()) processEvent(buffer);
        
    } finally {
        reader.releaseLock();
    }
}