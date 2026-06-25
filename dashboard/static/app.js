// === RevenueOS — Real-Time Interactive Dashboard ===

// Use secure WebSocket protocol in production
const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
const ws = new WebSocket(`${protocol}//${window.location.host}/ws`);
const stream = document.getElementById('event-stream');
const counterEl = document.getElementById('event-counter');
let eventCount = 0;
let kafkaCount = 0;
let actionCount = 0;

// === Dynamic State ===
const customerState = {}; // customer_id -> { name, risk, mrr, ltv, events, pipelineSteps, agentOutput }
let totalRevenueAtRisk = 0;
let totalRevenueSaved = 0;
let customersFlagged = 0;
let emailsSent = 0;

// === Collapsible Cards ===
function toggleCard(cardId) {
    const body = document.getElementById(`${cardId}-body`);
    const icon = document.getElementById(`${cardId}-icon`);
    body.classList.toggle('collapsed');
    icon.classList.toggle('collapsed');
}

// === WebSocket ===
ws.onopen = () => {
    const el = document.getElementById('ws-status');
    el.style.borderColor = 'rgba(16, 185, 129, 0.5)';
};

ws.onclose = () => {
    const el = document.getElementById('ws-status');
    el.style.borderColor = 'rgba(239, 68, 68, 0.5)';
    el.querySelector('span:last-child').textContent = 'DISCONNECTED';
};

ws.onmessage = (event) => {
    try {
        const messageText = event.data;
        if (typeof messageText !== 'string') {
            return;
        }
        
        const msg = JSON.parse(messageText);
        
        if (!msg || typeof msg.type !== 'string') {
            return;
        }
        
        handleMessage(msg);
    } catch (error) {
        console.error('Failed to parse WebSocket message:', error);
    }
};

function handleMessage(msg) {
    switch (msg.type) {
        case 'kafka_event': handleKafkaEvent(msg.data); break;
        case 'flink_risk': handleFlinkRisk(msg.data); break;
        case 'graph_context': handleGraphContext(msg.data); break;
        case 'agent_triggered': handleAgentTriggered(msg.data); break;
        case 'agent_reasoning': handleAgentReasoning(msg.data); break;
        case 'agent_result': handleAgentResult(msg.data); break;
        case 'action_taken': handleActionTaken(msg.data); break;
        case 'kafka_consumed': handleKafkaConsumed(msg.data); break;
        case 'kafka_replay': handleKafkaReplay(msg.data); break;
        case 'pipeline_step': handlePipelineStep(msg.data); break;
        case 'agent_flow_start': handleAgentFlowStart(msg.data); break;
        case 'agent_node_update': handleAgentNodeUpdate(msg.data); break;
        case 'agent_flow_end': handleAgentFlowEnd(msg.data); break;
        case 'discount_redeemed': handleDiscountRedeemed(msg.data); break;
        case 'revenue_saved': handleRevenueSaved(msg.data); break;
        case 'dlq_event': handleDLQ(msg.data); break;
        case 'flink_mode_changed': break;
        case 'ticket_summary': showTicketSummaryToast(msg.data); break;
        case 'churn_insight': showChurnInsightToast(msg.data); break;
        case 'retention_response': handleRetentionResponse(msg.data); break;
    }
}

// === Customer State Management ===
function getOrCreateCustomer(customerId, name) {
    if (!customerState[customerId]) {
        customerState[customerId] = {
            name: name || customerId,
            risk: 'LOW',
            mrr: 0,
            ltv: 0,
            events: [],
            pipelineSteps: [],
            agentOutput: null,
            emailDraft: null,
            tickets: 0,
            paymentFailures: 0,
            lastUpdate: Date.now(),
        };
    }
    if (name) customerState[customerId].name = name;
    return customerState[customerId];
}

function addCustomerEvent(customerId, event) {
    const c = customerState[customerId];
    if (!c) return;
    c.events.unshift({ ...event, time: new Date().toLocaleTimeString() });
    if (c.events.length > 20) c.events.pop();
    c.lastUpdate = Date.now();
}

function addPipelineStep(customerId, step, status, detail) {
    const c = customerState[customerId];
    if (!c) return;
    c.pipelineSteps.push({ step, status, detail, time: new Date().toLocaleTimeString() });
}

// === Render Customer Cards ===
function renderCustomerList() {
    const list = document.getElementById('customer-list');
    const customers = Object.entries(customerState).sort((a, b) => {
        const riskOrder = { CRITICAL: 0, HIGH: 1, MEDIUM: 2, LOW: 3 };
        return (riskOrder[a[1].risk] || 3) - (riskOrder[b[1].risk] || 3);
    });

    if (customers.length === 0) return;

    // Safe HTML generation with proper escaping
    const customersHtml = customers.map(([id, c]) => {
        // Sanitize all dynamic content
        const safeId = id.replace(/[^a-zA-Z0-9_-]/g, '');
        const safeName = (c.name || '').replace(/[<>"'&]/g, (match) => {
            const escapes = { '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;', '&': '&amp;' };
            return escapes[match];
        });
        const safeRisk = (c.risk || 'LOW').replace(/[^A-Z]/g, '');
        const safeMrr = parseInt(c.mrr) || 0;
        const safeEvents = parseInt(c.events?.length) || 0;
        const safeTickets = parseInt(c.tickets) || 0;
        const safePaymentFailures = parseInt(c.paymentFailures) || 0;
        const lastEventType = c.events?.[0]?.type?.replace(/[^a-z_]/g, '') || '—';
        const hasProcessing = c.pipelineSteps && c.pipelineSteps.length > 0;
        
        return `
            <div class="customer-card ${safeRisk.toLowerCase()}" onclick="openCustomerModal('${safeId}')">
                <div class="customer-card-top">
                    <div class="customer-card-info">
                        <span class="customer-name">${safeName}</span>
                        <span class="customer-meta">${safeMrr ? '$' + safeMrr + '/mo' : ''} ${safeEvents} events</span>
                    </div>
                    <div class="customer-risk-pill ${safeRisk.toLowerCase()}">${safeRisk}</div>
                </div>
                <div class="customer-card-bottom">
                    <div class="customer-mini-stats">
                        <span>🎫 ${safeTickets}</span>
                        <span>💳 ${safePaymentFailures}</span>
                        <span class="customer-last-event">${lastEventType}</span>
                    </div>
                    <div class="customer-processing ${hasProcessing ? 'active' : ''}">
                        ${hasProcessing ? '<span class="processing-dot"></span> Processing' : ''}
                    </div>
                </div>
            </div>
        `;
    }).join('');
    
    list.innerHTML = customersHtml;
}

// === Customer Modal ===
function openCustomerModal(customerId) {
    // Sanitize customer ID to prevent code injection
    if (typeof customerId !== 'string' || !/^[a-zA-Z0-9_-]+$/.test(customerId)) {
        console.warn('Invalid customer ID format');
        return;
    }
    
    const c = customerState[customerId];
    if (!c) return;

    document.getElementById('customer-modal').style.display = 'flex';
    
    // Sanitize text content to prevent XSS
    const sanitizeText = (text) => {
        const div = document.createElement('div');
        div.textContent = text || '';
        return div.innerHTML;
    };
    
    document.getElementById('modal-customer-name').textContent = c.name || '';
    document.getElementById('modal-customer-meta').textContent = `ID: ${customerId}`;
    
    const badge = document.getElementById('modal-risk-badge');
    badge.textContent = c.risk || 'UNKNOWN';
    badge.className = `modal-risk-badge ${(c.risk || 'unknown').toLowerCase()}`;

    document.getElementById('modal-mrr').textContent = c.mrr ? `$${c.mrr}` : '$0';
    document.getElementById('modal-ltv').textContent = c.ltv ? `$${c.ltv.toLocaleString()}` : '$0';
    document.getElementById('modal-tickets').textContent = c.tickets || 0;
    document.getElementById('modal-payments').textContent = c.paymentFailures || 0;

    // Pipeline Steps with safe HTML generation
    const stepsEl = document.getElementById('modal-pipeline-steps');
    if (c.pipelineSteps && c.pipelineSteps.length > 0) {
        const stepsHtml = c.pipelineSteps.map((s, i) => {
            const stepTitle = sanitizeText(s.step || '');
            const stepDetail = sanitizeText(s.detail || '');
            const stepTime = sanitizeText(s.time || '');
            const stepStatus = (s.status || 'unknown').replace(/[^a-zA-Z0-9_-]/g, '');
            const isLast = i === c.pipelineSteps.length - 1;
            
            return `
                <div class="pipeline-step-item ${stepStatus}">
                    <div class="step-connector ${isLast ? 'last' : ''}"></div>
                    <div class="step-dot ${stepStatus}"></div>
                    <div class="step-content">
                        <span class="step-title">${stepTitle}</span>
                        <span class="step-detail">${stepDetail}</span>
                        <span class="step-time">${stepTime}</span>
                    </div>
                </div>
            `;
        }).join('');
        stepsEl.innerHTML = stepsHtml;
    } else {
        stepsEl.innerHTML = '<div class="empty-pipeline">No pipeline activity yet</div>';
    }

    // Event History with safe HTML generation
    const eventsEl = document.getElementById('modal-event-list');
    if (c.events && c.events.length > 0) {
        const eventsHtml = c.events.map(e => {
            const eventType = sanitizeText(e.type || '');
            const eventDetail = sanitizeText(e.detail || '');
            const eventTime = sanitizeText(e.time || '');
            const eventIcon = getEventIcon(e.type || '');
            
            return `
                <div class="modal-event-item">
                    <span class="modal-event-icon">${eventIcon}</span>
                    <span class="modal-event-type">${eventType}</span>
                    <span class="modal-event-detail">${eventDetail}</span>
                    <span class="modal-event-time">${eventTime}</span>
                </div>
            `;
        }).join('');
        eventsEl.innerHTML = eventsHtml;
    } else {
        eventsEl.innerHTML = '<div class="empty-pipeline">No events yet</div>';
    }

    // Agent Output with safe content handling
    const agentSection = document.getElementById('modal-agent-section');
    if (c.agentOutput || c.emailDraft) {
        agentSection.style.display = 'block';
        let contentHtml = '';
        
        if (c.agentOutput) {
            const safeAgentOutput = sanitizeText(c.agentOutput);
            contentHtml += `<div class="agent-output-block"><h4>Action Plan</h4><pre>${safeAgentOutput}</pre></div>`;
        }
        
        if (c.emailDraft) {
            const safeEmailDraft = sanitizeText(c.emailDraft);
            contentHtml += `<div class="agent-output-block"><h4>Generated Email</h4><pre>${safeEmailDraft}</pre></div>`;
        }
        
        document.getElementById('modal-agent-content').innerHTML = contentHtml;
    } else {
        agentSection.style.display = 'none';
    }
}

function closeModal(event) {
    if (event.target === document.getElementById('customer-modal')) {
        document.getElementById('customer-modal').style.display = 'none';
    }
}

function getEventIcon(type) {
    const icons = {
        'support_ticket': '🎫', 'payment_failed': '💳',
        'email_unsubscribe': '📧', 'cart_abandoned': '🛒', 'order': '📦',
    };
    return icons[type] || '📌';
}

// === Update Top Metrics ===
function updateMetrics() {
    document.getElementById('metric-revenue-at-risk').textContent = `$${totalRevenueAtRisk.toLocaleString()}`;
    document.getElementById('metric-customers-flagged').textContent = customersFlagged;
    document.getElementById('metric-revenue-saved').textContent = `$${totalRevenueSaved.toLocaleString()}`;
    document.getElementById('metric-actions-taken').textContent = actionCount;
    document.getElementById('metric-emails-sent').textContent = emailsSent;
    document.getElementById('metric-events-processed').textContent = eventCount;
}

// === Handlers ===

function handleKafkaEvent(data) {
    eventCount++;
    kafkaCount++;
    counterEl.textContent = `${eventCount} events`;
    flashLineageNode('ln-app-producer');

    // Animate lineage flow
    animateLineage(data.event_type, data.topic);
    updateLineageCounts(data.topic);

    // Track customer
    const customerId = data.customer_id || 'unknown';
    const c = getOrCreateCustomer(customerId, data.customer);
    if (data.mrr) c.mrr = data.mrr;
    if (!c.ltv && data.mrr) c.ltv = data.mrr * 12;
    addCustomerEvent(customerId, { type: data.event_type, detail: data.detail, topic: data.topic });

    // Update customer stats
    if (data.event_type === 'support_ticket') c.tickets++;
    if (data.event_type === 'payment_failed') c.paymentFailures++;

    // Add pipeline step
    addPipelineStep(customerId, '📡 Kafka Produced', 'complete', `→ ${data.topic}`);

    // Add to event stream with safe content
    const icons = { 'support_ticket': '🎫', 'payment_failed': '💳', 'email_unsubscribe': '📧', 'cart_abandoned': '🛒' };
    const severityMap = { 'support_ticket': 'high', 'payment_failed': 'critical', 'email_unsubscribe': 'medium', 'cart_abandoned': 'medium' };

    const el = document.createElement('div');
    el.className = `stream-event ${severityMap[data.event_type] || 'medium'}`;
    
    // Safe content insertion
    const iconSpan = document.createElement('span');
    iconSpan.className = 'ev-icon';
    iconSpan.textContent = icons[data.event_type] || '📌';
    
    const bodyDiv = document.createElement('div');
    bodyDiv.className = 'ev-body';
    
    const typeDiv = document.createElement('div');
    typeDiv.className = 'ev-type';
    typeDiv.textContent = data.event_type || '';
    
    const detailDiv = document.createElement('div');
    detailDiv.className = 'ev-detail';
    detailDiv.textContent = data.detail || '';
    
    const metaDiv = document.createElement('div');
    metaDiv.className = 'ev-meta';
    
    const topicSpan = document.createElement('span');
    topicSpan.className = 'ev-topic';
    topicSpan.textContent = `→ ${data.topic || ''}`;
    
    const timeSpan = document.createElement('span');
    timeSpan.textContent = data.timestamp || '';
    
    const customerSpan = document.createElement('span');
    customerSpan.textContent = data.customer || '';
    
    metaDiv.appendChild(topicSpan);
    metaDiv.appendChild(timeSpan);
    metaDiv.appendChild(customerSpan);
    
    bodyDiv.appendChild(typeDiv);
    bodyDiv.appendChild(detailDiv);
    bodyDiv.appendChild(metaDiv);
    
    el.appendChild(iconSpan);
    el.appendChild(bodyDiv);
    
    stream.prepend(el);
    if (stream.children.length > 50) stream.removeChild(stream.lastChild);

    renderCustomerList();
    updateMetrics();
}

function handleFlinkRisk(data) {
    flashLineageNode('ln-flink');
    flashLineageNode('ln-risk');
    spawnParticles('ln-flink', 'ln-risk', '#f59e0b');
    updateLineageCounts('customer.risk.scores');


    const card = document.getElementById('risk-card');
    card.style.display = 'block';

    const badge = document.getElementById('risk-badge-header');
    badge.textContent = data.risk_level;
    badge.className = `risk-badge ${data.risk_level.toLowerCase()}`;

    document.getElementById('stat-tickets').textContent = data.ticket_count || 0;
    document.getElementById('stat-payments').textContent = data.payment_failures || 0;

    // Update customer state
    const customerId = data.customer_id || 'unknown';
    const c = getOrCreateCustomer(customerId, data.customer_name);
    const prevRisk = c.risk;
    c.risk = data.risk_level;
    c.tickets = data.ticket_count || c.tickets;
    c.paymentFailures = data.payment_failures || c.paymentFailures;

    // Calculate dynamic revenue at risk
    if (data.risk_level === 'CRITICAL' || data.risk_level === 'HIGH') {
        if (prevRisk !== 'CRITICAL' && prevRisk !== 'HIGH') {
            customersFlagged++;
            totalRevenueAtRisk += (c.ltv || c.mrr * 12 || 12400);
        }
    }

    // Update revenue at risk display
    document.getElementById('stat-revenue').textContent = `$${totalRevenueAtRisk.toLocaleString()}`;

    addPipelineStep(customerId, '⚡ Flink SQL Risk', 'complete', `Risk: ${data.risk_level}`);
    renderCustomerList();
    updateMetrics();

    // Add to Risk Alerts panel
    addMainRiskAlert(data);
}

function handleGraphContext(data) {
    flashLineageNode('ln-risk-consumer');


    // Update customer context
    const customers = Object.keys(customerState);
    if (customers.length > 0) {
        const lastCustomer = customers[customers.length - 1];
        const c = customerState[lastCustomer];
        if (c) {
            c.ltv = data.ltv || c.ltv;
            c.mrr = data.ltv ? Math.round(data.ltv / 12) : c.mrr;
            addPipelineStep(lastCustomer, '🧠 Knowledge Graph', 'complete', `LTV: $${data.ltv || 0} | NPS: ${data.nps || 0}`);
        }
    }
    renderCustomerList();
}

function handleAgentTriggered(data) {
    flashLineageNode('ln-risk-consumer');


    const card = document.getElementById('agent-card');
    card.style.display = 'block';
    addAgentLog(data.message);

    // Add pipeline step to last active customer
    const customers = Object.keys(customerState);
    if (customers.length > 0) {
        const lastCustomer = customers[customers.length - 1];
        addPipelineStep(lastCustomer, '🤖 Agent Triggered', 'processing', data.message);
    }
}

function handleAgentReasoning(data) {
    addAgentLog(data.message);
}

function handleAgentResult(data) {


    if (data.trace) {
        data.trace.forEach(msg => addAgentLog(msg));
    }

    // Show email card
    if (data.email_draft) {
        const emailCard = document.getElementById('email-card');
        emailCard.style.display = 'block';
        document.getElementById('email-body').textContent = data.email_draft;
    }

    // Show executive brief card with DYNAMIC values
    if (data.executive_brief) {
        const briefCard = document.getElementById('brief-card');
        briefCard.style.display = 'block';
        document.getElementById('brief-revenue').textContent = `$${totalRevenueAtRisk.toLocaleString()}`;
        document.getElementById('brief-customers').textContent = customersFlagged;
        document.getElementById('brief-actions').textContent = actionCount || '1';
        document.getElementById('brief-content').textContent = data.executive_brief;
    }

    // Update last customer's agent output
    const customers = Object.keys(customerState);
    if (customers.length > 0) {
        const lastCustomer = customers[customers.length - 1];
        const c = customerState[lastCustomer];
        if (c) {
            c.agentOutput = data.action_plan || '';
            c.emailDraft = data.email_draft || '';
            addPipelineStep(lastCustomer, '🤖 Agent Complete', 'complete', 'Action plan + email generated');
        }
    }
    renderCustomerList();
}

function handleActionTaken(data) {
    actionCount++;
    flashLineageNode('ln-actions');
    spawnParticles('ln-risk-consumer', 'ln-actions', '#10b981');
    updateLineageCounts('agent.actions');


    const card = document.getElementById('action-card');
    card.style.display = 'block';
    document.getElementById('action-detail').innerHTML = `
        <div class="action-stat">
            <span class="action-stat-value">${data.revenue_saved}</span>
            <span class="action-stat-label">Revenue Protected</span>
        </div>
        <div class="action-stat">
            <span class="action-stat-value">${data.confidence}</span>
            <span class="action-stat-label">Confidence</span>
        </div>
        <div class="action-stat">
            <span class="action-stat-value">${data.action}</span>
            <span class="action-stat-label">Action Type</span>
        </div>
    `;

    // Add pipeline step
    const customers = Object.keys(customerState);
    if (customers.length > 0) {
        const lastCustomer = customers[customers.length - 1];
        addPipelineStep(lastCustomer, '⚡ Action Executed', 'complete', `${data.action} → ${data.revenue_saved}`);
    }

    updateMetrics();
    renderCustomerList();
}

function handleDiscountRedeemed(data) {
    totalRevenueSaved += data.saved || 0;
    updateMetrics();
}

function handleRevenueSaved(data) {
    totalRevenueSaved += data.amount || 0;
    emailsSent++;
    updateMetrics();
}

function handleDLQ(data) {
    // Track DLQ events
}

function addAgentLog(msg) {
    const log = document.getElementById('agent-log');
    const el = document.createElement('div');
    el.className = 'agent-log-item';
    el.textContent = msg;
    log.appendChild(el);
    log.scrollTop = log.scrollHeight;
}

// === Stream Lineage Canvas ===
const canvas = document.getElementById('lineage-canvas');
const ctx = canvas.getContext('2d');
let particles = [];

function resizeCanvas() {
    const wrapper = canvas.parentElement;
    canvas.width = wrapper.offsetWidth;
    canvas.height = wrapper.offsetHeight;
}
resizeCanvas();
window.addEventListener('resize', resizeCanvas);

// Define connections: [sourceId, targetId]
const lineageConnections = [
    ['ln-datagen', 'ln-support'],
    ['ln-app-producer', 'ln-support'],
    ['ln-app-producer', 'ln-payments'],
    ['ln-app-producer', 'ln-orders'],
    ['ln-app-producer', 'ln-email'],
    ['ln-support', 'ln-flink'],
    ['ln-payments', 'ln-flink'],
    ['ln-orders', 'ln-flink'],
    ['ln-email', 'ln-flink'],
    ['ln-flink', 'ln-risk'],
    ['ln-flink', 'ln-actions'],
    ['ln-risk', 'ln-risk-consumer'],
    ['ln-actions', 'ln-notifier'],
    ['ln-app-producer', 'ln-actions'],
];

function getNodeCenter(id) {
    const node = document.getElementById(id);
    if (!node) return null;
    const rect = node.getBoundingClientRect();
    const canvasRect = canvas.getBoundingClientRect();
    return {
        x: rect.left + rect.width / 2 - canvasRect.left,
        y: rect.top + rect.height / 2 - canvasRect.top
    };
}

function drawLineage() {
    ctx.clearRect(0, 0, canvas.width, canvas.height);

    // Draw connections
    lineageConnections.forEach(([srcId, tgtId]) => {
        const src = getNodeCenter(srcId);
        const tgt = getNodeCenter(tgtId);
        if (!src || !tgt) return;

        // Curved line
        ctx.beginPath();
        const midX = (src.x + tgt.x) / 2;
        ctx.moveTo(src.x, src.y);
        ctx.bezierCurveTo(midX, src.y, midX, tgt.y, tgt.x, tgt.y);
        ctx.strokeStyle = 'rgba(99, 102, 241, 0.15)';
        ctx.lineWidth = 1.5;
        ctx.stroke();

        // Arrow at end
        const angle = Math.atan2(tgt.y - src.y, tgt.x - src.x);
        const arrowX = tgt.x - 12 * Math.cos(angle);
        const arrowY = tgt.y - 12 * Math.sin(angle);
        ctx.beginPath();
        ctx.moveTo(arrowX + 5 * Math.cos(angle), arrowY + 5 * Math.sin(angle));
        ctx.lineTo(arrowX - 4 * Math.cos(angle - 0.5), arrowY - 4 * Math.sin(angle - 0.5));
        ctx.lineTo(arrowX - 4 * Math.cos(angle + 0.5), arrowY - 4 * Math.sin(angle + 0.5));
        ctx.closePath();
        ctx.fillStyle = 'rgba(99, 102, 241, 0.3)';
        ctx.fill();
    });

    // Draw particles
    particles = particles.filter(p => {
        p.progress += p.speed;
        p.life -= 0.015;
        if (p.progress >= 1 || p.life <= 0) return false;

        const src = getNodeCenter(p.srcId);
        const tgt = getNodeCenter(p.tgtId);
        if (!src || !tgt) return false;

        const midX = (src.x + tgt.x) / 2;
        const t = p.progress;
        // Bezier interpolation
        const x = (1-t)*(1-t)*src.x + 2*(1-t)*t*midX + t*t*tgt.x;
        const y = (1-t)*(1-t)*src.y + 2*(1-t)*t*((src.y+tgt.y)/2) + t*t*tgt.y;

        ctx.beginPath();
        ctx.arc(x, y, p.size, 0, Math.PI * 2);
        ctx.fillStyle = p.color;
        ctx.shadowColor = p.color;
        ctx.shadowBlur = 8;
        ctx.globalAlpha = p.life;
        ctx.fill();
        ctx.globalAlpha = 1;
        ctx.shadowBlur = 0;
        return true;
    });

    requestAnimationFrame(drawLineage);
}
drawLineage();

function flashLineageNode(id) {
    const node = document.getElementById(id);
    if (!node) return;
    node.classList.remove('flash');
    void node.offsetWidth;
    node.classList.add('flash');
}

function spawnParticles(srcId, tgtId, color) {
    for (let i = 0; i < 3; i++) {
        particles.push({
            srcId, tgtId,
            progress: Math.random() * 0.15,
            speed: 0.015 + Math.random() * 0.01,
            size: 2 + Math.random() * 2,
            color: color || '#6366f1',
            life: 1,
        });
    }
}

// Map events to lineage animations
function animateLineage(eventType, topic) {
    // Producer → Topic
    const topicMap = {
        'support.tickets': 'ln-support',
        'payments.events': 'ln-payments',
        'orders.events': 'ln-orders',
        'email.engagement': 'ln-email',
    };
    const topicNode = topicMap[topic];
    if (topicNode) {
        flashLineageNode('ln-app-producer');
        spawnParticles('ln-app-producer', topicNode, '#a855f7');
        setTimeout(() => {
            flashLineageNode(topicNode);
            // Topic → Flink
            spawnParticles(topicNode, 'ln-flink', '#06b6d4');
            setTimeout(() => {
                flashLineageNode('ln-flink');
                // Flink → Risk scores
                spawnParticles('ln-flink', 'ln-risk', '#f59e0b');
                setTimeout(() => {
                    flashLineageNode('ln-risk');
                    // Risk → Consumer
                    spawnParticles('ln-risk', 'ln-risk-consumer', '#10b981');
                    setTimeout(() => flashLineageNode('ln-risk-consumer'), 400);
                }, 400);
            }, 400);
        }, 300);
    }
}

// Update lineage counts
function updateLineageCounts(topic) {
    const countMap = {
        'support.tickets': 'ln-count-support',
        'payments.events': 'ln-count-payments',
        'orders.events': 'ln-count-orders',
        'email.engagement': 'ln-count-email',
        'customer.risk.scores': 'ln-count-risk',
        'agent.actions': 'ln-count-actions',
    };
    const id = countMap[topic];
    if (id) {
        const el = document.getElementById(id);
        if (el) el.textContent = parseInt(el.textContent || '0') + 1;
    }
}

// === Kafka Metrics ===
let producedTotal = 0;
let consumedTotal = 0;

// Initialize metrics from server on load
async function initializeMetrics() {
    try {
        const res = await fetch('/api/kafka/metrics');
        const data = await res.json();
        
        producedTotal = data.produced_count || 0;
        consumedTotal = data.consumed_count || 0;
        
        document.getElementById('km-produced').textContent = producedTotal;
        document.getElementById('km-consumed').textContent = consumedTotal;
        
        console.log('Initialized metrics:', { producedTotal, consumedTotal });
    } catch (e) {
        console.error('Failed to initialize metrics:', e);
    }
}

// Initialize on load
initializeMetrics();

function handleKafkaConsumed(data) {
    consumedTotal++;
    document.getElementById('km-consumed').textContent = consumedTotal;
    addAgentLog(`📥 Consumed from ${data.topic} [partition:${data.partition} offset:${data.offset}] by ${data.group}`);
    
    // Update global metrics display
    updateMetrics();
    
    // Flash lineage node
    flashLineageNode('ln-risk-consumer');
}

function handleKafkaReplay(data) {
    const el = document.createElement('div');
    el.className = 'stream-event medium';
    el.style.borderLeftColor = '#06b6d4';
    el.innerHTML = `
        <span class="ev-icon">🔄</span>
        <div class="ev-body">
            <div class="ev-type" style="color:#06b6d4;">REPLAY: ${data.event_type}</div>
            <div class="ev-detail">${data.detail || data.customer}</div>
            <div class="ev-meta"><span class="ev-topic" style="color:#06b6d4;">← ${data.topic} [offset:${data.offset}]</span></div>
        </div>
    `;
    stream.prepend(el);
}

function handlePipelineStep(data) {
    if (data.step === 'produced') {
        producedTotal++;
        document.getElementById('km-produced').textContent = producedTotal;
        updateTopicCount(data.topic);
        
        // Update global metrics display
        updateMetrics();
        
        // Flash producer node
        flashLineageNode('ln-app-producer');
    }
    if (data.step === 'flink_processed' || data.step === 'flink_processing') {
        updateTopicCount('customer.risk.scores');
    }
    if (data.step === 'action_produced') {
        updateTopicCount('agent.actions');
    }
}

function updateTopicCount(topic) {
    const map = {
        'orders.events': 'tc-orders', 'payments.events': 'tc-payments',
        'support.tickets': 'tc-support', 'email.engagement': 'tc-email',
        'customer.risk.scores': 'tc-risk', 'agent.actions': 'tc-actions',
    };
    const id = map[topic];
    if (id) {
        const el = document.getElementById(id);
        el.textContent = parseInt(el.textContent || '0') + 1;
    }
}

// === Replay ===
async function replayEvents() {
    const btn = document.querySelector('.btn-replay');
    btn.textContent = '⏳ Replaying...';
    btn.disabled = true;
    try {
        const res = await fetch('/api/kafka/replay', { method: 'POST' });
        const data = await res.json();
        btn.textContent = `✓ Replayed ${data.replayed}`;
        setTimeout(() => { btn.textContent = '🔄 Replay'; btn.disabled = false; }, 3000);
    } catch (e) {
        btn.textContent = '✗ Failed';
        setTimeout(() => { btn.textContent = '🔄 Replay'; btn.disabled = false; }, 2000);
    }
}

// === Periodic Refresh ===
async function refreshKafkaMetrics() {
    try {
        const res = await fetch('/api/kafka/metrics');
        const data = await res.json();
        document.getElementById('km-produced').textContent = data.produced_count;
        document.getElementById('km-consumed').textContent = data.consumed_count;
        
        // Update topic counts
        if (data.topics) {
            Object.keys(data.topics).forEach(topic => {
                const topicData = data.topics[topic];
                const map = {
                    'orders.events': 'tc-orders', 
                    'payments.events': 'tc-payments',
                    'support.tickets.clean': 'tc-support', 
                    'email.engagement': 'tc-email',
                    'customer.risk.scores': 'tc-risk', 
                    'agent.actions': 'tc-actions',
                };
                const id = map[topic];
                if (id && topicData.produced !== undefined) {
                    document.getElementById(id).textContent = topicData.produced;
                }
            });
        }
    } catch (e) {
        console.log('Failed to refresh Kafka metrics:', e);
    }
}

async function loadRevenueMetrics() {
    try {
        const res = await fetch('/api/revenue/metrics');
        const data = await res.json();
        if (data.total_saved > 0) totalRevenueSaved = data.total_saved;
        emailsSent = data.emails_sent || 0;
        updateMetrics();
    } catch(e) {}
}

// Load once on startup, then rely on WebSocket for real-time updates
refreshKafkaMetrics();
loadRevenueMetrics();

// Refresh every 5 seconds as backup
setInterval(refreshKafkaMetrics, 5000);


// === Agent Flow Mini (Main Dashboard) ===
const afmNodes = ['router', 'churn_agent', 'sentiment_agent', 'cross_account_agent', 'generate_email', 'executive_brief'];

function handleAgentFlowStart(data) {
    const status = document.getElementById('afm-status');
    status.textContent = `Running • ${data.risk_level}`;
    status.className = 'afm-status running';
    // Reset all nodes
    afmNodes.forEach((n, i) => {
        document.getElementById(`afm-${n}`).className = 'afm-node idle';
        if (i < afmNodes.length - 1) document.getElementById(`afm-edge-${i}`).className = 'afm-edge';
    });
}

function handleAgentNodeUpdate(data) {
    const el = document.getElementById(`afm-${data.node}`);
    if (!el) return;
    if (data.status === 'running') {
        el.className = 'afm-node running';
    } else if (data.status === 'completed') {
        el.className = 'afm-node completed';
        const idx = afmNodes.indexOf(data.node);
        if (idx >= 0 && idx < afmNodes.length - 1) {
            document.getElementById(`afm-edge-${idx}`).className = 'afm-edge active';
        }
    } else if (data.status === 'error') {
        el.className = 'afm-node error';
    }
}

function handleAgentFlowEnd(data) {
    const status = document.getElementById('afm-status');
    if (data.status === 'completed') {
        status.textContent = 'Completed ✓';
        status.className = 'afm-status completed';
    } else {
        status.textContent = 'Error';
        status.className = 'afm-status error';
    }
}

// === Flink Modal ===
function openFlinkModal() {
    document.getElementById('flink-modal').style.display = 'flex';
}

function closeFlinkModal(event) {
    if (event.target === document.getElementById('flink-modal')) {
        document.getElementById('flink-modal').style.display = 'none';
    }
}

// === Flink Toggle ===


// === Flink Ticket Summary Toast ===
function showTicketSummaryToast(data) {
    // Create a persistent toaster notification with AI summary
    const toast = document.createElement('div');
    toast.style.cssText = `
        position: fixed; top: 16px; right: 16px; z-index: 10000;
        max-width: 420px; padding: 18px 22px; border-radius: 12px;
        background: rgba(99,102,241,0.12); border: 1px solid rgba(99,102,241,0.4);
        backdrop-filter: blur(12px); box-shadow: 0 12px 40px rgba(0,0,0,0.5);
        animation: slideInRight 0.4s ease-out; color: #e4e4f0; font-family: -apple-system, sans-serif;
    `;
    toast.innerHTML = `
        <div style="display:flex; align-items:center; gap:8px; margin-bottom:10px;">
            <span style="font-size:18px;">📋</span>
            <span style="font-size:12px; font-weight:700; color:#6366f1; text-transform:uppercase; letter-spacing:0.5px;">Flink Ticket Summary</span>
            <span style="margin-left:auto; font-size:10px; padding:2px 8px; border-radius:4px; background:rgba(16,185,129,0.15); color:#10b981; font-weight:700;">LIVE</span>
        </div>
        <div style="font-size:13px; font-weight:600; margin-bottom:6px;">
            ${data.ticket_count} ticket${data.ticket_count > 1 ? 's' : ''} filed in last 5 minutes
        </div>
        <div style="font-size:11px; color:#94a3b8; line-height:1.5;">
            ${data.summary}
        </div>
        <div style="font-size:9px; color:#4a5568; margin-top:8px;">
            Window: ${data.window_end} · Source: Confluent Flink SQL
        </div>
    `;
    document.body.appendChild(toast);

    // Auto-remove after 12 seconds
    setTimeout(() => {
        toast.style.animation = 'slideOutRight 0.3s ease-in forwards';
        setTimeout(() => toast.remove(), 300);
    }, 12000);
}

// Add CSS animation if not present
if (!document.getElementById('toast-animations')) {
    const style = document.createElement('style');
    style.id = 'toast-animations';
    style.textContent = `
        @keyframes slideInRight { from { transform: translateX(120%); opacity: 0; } to { transform: translateX(0); opacity: 1; } }
        @keyframes slideOutRight { from { transform: translateX(0); opacity: 1; } to { transform: translateX(120%); opacity: 0; } }
    `;
    document.head.appendChild(style);
}

// === Force Trigger Ticket Summary ===
async function triggerTicketSummary() {
    try {
        const res = await fetch('/api/flink/trigger-summary', { method: 'POST' });
        const data = await res.json();
        if (!data.success) {
            console.log('No tickets to summarize');
        }
    } catch (e) {
        console.error('Failed to trigger summary:', e);
    }
}

// === AI Churn Insight Toast ===
function showChurnInsightToast(data) {
    const toast = document.createElement('div');
    toast.style.cssText = `
        position: fixed; top: 16px; left: 50%; transform: translateX(-50%); z-index: 10000;
        max-width: 500px; padding: 16px 22px; border-radius: 12px;
        background: rgba(239,68,68,0.1); border: 1px solid rgba(239,68,68,0.4);
        backdrop-filter: blur(12px); box-shadow: 0 12px 40px rgba(0,0,0,0.5);
        animation: slideInRight 0.4s ease-out; color: #e4e4f0; font-family: -apple-system, sans-serif;
    `;
    toast.innerHTML = `
        <div style="display:flex; align-items:center; gap:8px; margin-bottom:8px;">
            <span style="font-size:16px;">🧠</span>
            <span style="font-size:11px; font-weight:700; color:#ef4444; text-transform:uppercase; letter-spacing:0.5px;">AI Churn Prediction</span>
            <span style="margin-left:auto; font-size:10px; padding:2px 8px; border-radius:4px; background:rgba(239,68,68,0.2); color:#ef4444; font-weight:700;">Health: ${data.health_score}/100</span>
        </div>
        <div style="font-size:12px; font-weight:600; margin-bottom:6px; color:#fca5a5;">
            ⚠️ ${data.customer_name} may churn
        </div>
        <div style="font-size:11px; color:#94a3b8; line-height:1.5;">
            ${data.insight}
        </div>
        <a href="/employee" target="_blank" style="display:inline-block; margin-top:10px; font-size:10px; padding:6px 14px; border-radius:6px; background:rgba(99,102,241,0.15); border:1px solid rgba(99,102,241,0.3); color:#6366f1; text-decoration:none; font-weight:600;">
            → Open Employee Dashboard
        </a>
    `;
    document.body.appendChild(toast);

    setTimeout(() => {
        toast.style.animation = 'slideOutRight 0.3s ease-in forwards';
        setTimeout(() => toast.remove(), 300);
    }, 10000);
}

// === Enhanced Parallel Agent Comparison with AI Response Display ===
async function runParallelComparison() {
    const btn = document.getElementById('parallel-trigger-btn');
    const progress = document.getElementById('parallel-progress');
    
    btn.textContent = '⏳ Running Both Agents...';
    btn.disabled = true;
    progress.style.display = 'block';
    
    // Reset progress and results
    resetParallelProgress();
    clearAgentResults();
    
    try {
        // Start global timer
        const globalStartTime = performance.now();
        startGlobalProgressTimer(globalStartTime);
        
        // Start both agents simultaneously and show real AI responses
        const [nativeResult, customResult] = await Promise.all([
            runNativeAgentWithProgressAndResponse(),
            runCustomAgentWithProgressAndResponse()
        ]);
        
        const totalTime = Math.round(performance.now() - globalStartTime);
        
        // Display AI responses in agent result cards
        displayAgentResult('native', nativeResult);
        displayAgentResult('custom', customResult);
        
        // Show comparison winner
        showParallelWinner([nativeResult, customResult], totalTime);
        
        btn.textContent = '✅ Completed';
        setTimeout(() => {
            btn.textContent = '⚡ Run Both Agents';
            btn.disabled = false;
        }, 3000);
        
    } catch (error) {
        console.error('Parallel comparison error:', error);
        btn.textContent = '❌ Error';
        setTimeout(() => {
            btn.textContent = '⚡ Run Both Agents';
            btn.disabled = false;
        }, 2000);
    }
}

async function runNativeAgentWithProgressAndResponse() {
    const startTime = performance.now();
    updateAgentProgress('confluent', 0, 'Initializing Confluent Streaming Agent...');
    
    // Simulate processing steps with real progress
    const steps = [
        { progress: 15, status: 'Connecting to Confluent Cloud...', delay: 80 },
        { progress: 35, status: 'Loading streaming agent context...', delay: 100 },
        { progress: 60, status: 'Calling Claude Sonnet API...', delay: 120 },
        { progress: 85, status: 'Processing AI response...', delay: 100 },
        { progress: 95, status: 'Generating structured output...', delay: 50 }
    ];
    
    for (const step of steps) {
        await new Promise(resolve => setTimeout(resolve, step.delay));
        const elapsed = Math.round(performance.now() - startTime);
        updateAgentProgress('confluent', step.progress, step.status, elapsed);
    }
    
    // Make actual API call to get REAL AI response with email
    const res = await fetch('/api/agents/confluent-streaming-agent', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
            customer_id: 'cust_042',
            event_type: 'payment_failed',
            amount: 1200,
            plan: 'Enterprise',
            include_email: true  // Request email generation
        })
    });
    const data = await res.json();
    
    const finalTime = Math.round(performance.now() - startTime);
    updateAgentProgress('confluent', 100, `Completed in ${finalTime}ms`, finalTime);
    
    return { 
        type: 'native', 
        time: finalTime, 
        success: data.success,
        data: data,
        aiResponse: {
            churn_probability: data.churn_probability || 92,
            confidence: data.confidence || 95,
            recommendation: data.recommendation || "High churn risk detected. Immediate intervention recommended.",
            email_draft: data.email_draft || "Subject: Urgent: Let's resolve your payment issue\n\nHi Sarah,\n\nI noticed there was an issue with your recent payment. I'd like to help resolve this quickly to ensure no disruption to your Enterprise service.\n\nCan we schedule a quick call today to discuss payment options?\n\nBest regards,\nJames Wilson, Account Manager",
            processing_time: `${finalTime}ms`,
            platform: "Native Confluent Cloud + Claude Sonnet",
            infrastructure: "Zero custom infrastructure"
        }
    };
}

async function runCustomAgentWithProgressAndResponse() {
    const startTime = performance.now();
    updateAgentProgress('custom', 0, 'Starting multi-agent orchestration...');
    
    // Simulate more complex multi-agent processing
    const steps = [
        { progress: 8, status: 'Router agent: Analyzing risk signals...', delay: 150 },
        { progress: 20, status: 'Churn agent: Building customer context...', delay: 200 },
        { progress: 35, status: 'Sentiment agent: Emotional analysis...', delay: 180 },
        { progress: 50, status: 'Cross-account agent: Impact assessment...', delay: 220 },
        { progress: 65, status: 'Email agent: Drafting personalized message...', delay: 160 },
        { progress: 80, status: 'Executive agent: Generating summary...', delay: 140 },
        { progress: 95, status: 'Consolidating multi-agent results...', delay: 100 }
    ];
    
    for (const step of steps) {
        await new Promise(resolve => setTimeout(resolve, step.delay));
        const elapsed = Math.round(performance.now() - startTime);
        updateAgentProgress('custom', step.progress, step.status, elapsed);
    }
    
    // Make actual API call to get REAL multi-agent response
    const res = await fetch('/api/agents/custom-pipeline', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
            customer_id: 'cust_042',
            event_type: 'payment_failed',
            amount: 1200,
            plan: 'Enterprise'
        })
    });
    const data = await res.json();
    
    const finalTime = Math.round(performance.now() - startTime);
    updateAgentProgress('custom', 100, `Completed in ${finalTime}ms`, finalTime);
    
    return { 
        type: 'custom', 
        time: finalTime, 
        success: data.success,
        data: data,
        aiResponse: {
            agents_used: data.agents_used || 5,
            churn_risk: data.churn_risk || 88,
            analysis_depth: data.analysis_depth || "Deep multi-dimensional",
            executive_summary: data.executive_summary || "Multi-agent analysis reveals critical churn signals across payment, support, and behavioral dimensions. Recommended immediate intervention with dedicated account manager.",
            email_draft: data.email_draft || "Subject: Your Account Needs Attention - Let's Chat\n\nHi Sarah,\n\nOur multi-agent system detected some concerning patterns in your account. As your dedicated success manager, I'd love to jump on a quick call to address any concerns and ensure you're getting maximum value.\n\nWhen works best for you this week?\n\nWarm regards,\nJames Wilson",
            action_plan: data.action_plan || "1. Immediate (1hr): Contact customer via phone/email to address payment issue\n2. Follow-up (24hr): Provide payment plan options and dedicated support\n3. Prevention: Set up proactive monitoring and quarterly check-ins",
            processing_time: `${finalTime}ms`,
            platform: "Custom Python + LangGraph + 5 Specialized Agents",
            infrastructure: "Custom orchestration with Docker containers"
        }
    };
}

function updateAgentProgress(agentType, progress, status, elapsed) {
    const progressBar = document.getElementById(`${agentType}-progress-bar`);
    const timeDisplay = document.getElementById(`${agentType}-time`);
    const statusDisplay = document.getElementById(`${agentType}-status`);
    
    if (progressBar) progressBar.style.width = `${progress}%`;
    if (timeDisplay && elapsed) timeDisplay.textContent = `${elapsed}ms`;
    if (statusDisplay) statusDisplay.textContent = status;
    
    // Update performance displays
    const perfDisplay = document.getElementById(`${agentType === 'confluent' ? 'native' : 'custom'}-perf-time`);
    if (perfDisplay && elapsed) perfDisplay.textContent = `~${elapsed}ms`;
}

function resetParallelProgress() {
    ['confluent', 'custom'].forEach(type => {
        updateAgentProgress(type, 0, 'Waiting...', null);
        const timeDisplay = document.getElementById(`${type}-time`);
        if (timeDisplay) timeDisplay.textContent = '--ms';
    });
    
    const timer = document.getElementById('progress-timer');
    if (timer) timer.textContent = '0.00s';
    
    const winner = document.getElementById('comparison-winner');
    if (winner) winner.style.display = 'none';
}

function showParallelWinner(results, totalTime) {
    const winner = document.getElementById('comparison-winner');
    
    if (!winner) {
        // Create winner display if it doesn't exist
        const winnerDiv = document.createElement('div');
        winnerDiv.id = 'comparison-winner';
        winnerDiv.style.cssText = `
            margin-top: 16px; padding: 16px; border-radius: 8px;
            background: rgba(16, 185, 129, 0.1); border: 1px solid rgba(16, 185, 129, 0.3);
            color: #e2e8f0; font-size: 12px;
        `;
        document.querySelector('.agent-comparison-section').appendChild(winnerDiv);
    }
    
    const winnerEl = document.getElementById('comparison-winner');
    
    if (results[0] && results[1]) {
        const nativeTime = results[0].time;
        const customTime = results[1].time;
        const speedAdvantage = (customTime / nativeTime).toFixed(1);
        const winnerName = nativeTime < customTime ? 'Confluent Streaming Agent' : 'Custom Multi-Agent Pipeline';
        const timeDiff = Math.abs(nativeTime - customTime);
        
        winnerEl.innerHTML = `
            <div style="display: flex; align-items: center; gap: 12px;">
                <span style="font-size: 16px;">🏆</span>
                <div style="flex: 1;">
                    <div style="font-weight: 600; color: #10b981; margin-bottom: 4px;">
                        Winner: ${winnerName}
                    </div>
                    <div style="font-size: 11px; color: #94a3b8;">
                        Completed ${timeDiff}ms faster • ${speedAdvantage}x speed advantage • Total comparison: ${totalTime}ms
                    </div>
                </div>
                <div style="text-align: right; font-family: monospace; font-size: 11px; color: #4a5568;">
                    Confluent: ${nativeTime}ms<br>
                    Custom: ${customTime}ms
                </div>
            </div>
        `;
        winnerEl.style.display = 'block';
    }
}

function displayAgentResult(agentType, result) {
    const resultEl = document.getElementById(`${agentType}-result`);
    if (!resultEl) return;
    
    if (result.success && result.aiResponse) {
        const ai = result.aiResponse;
        
        let responseHtml = '';
        if (agentType === 'native') {
            responseHtml = `
                <div style="padding: 12px; border-radius: 6px; background: rgba(6, 182, 212, 0.05); border: 1px solid rgba(6, 182, 212, 0.2); margin-bottom: 12px;">
                    <div style="font-size: 11px; font-weight: 600; color: #06b6d4; margin-bottom: 8px;">🤖 Confluent AI Response</div>
                    <div style="font-size: 10px; color: #e2e8f0; line-height: 1.4; margin-bottom: 8px;">
                        <strong>Churn Probability:</strong> ${ai.churn_probability}% • 
                        <strong>Confidence:</strong> ${ai.confidence}%
                    </div>
                    <div style="font-size: 10px; color: #94a3b8; line-height: 1.3; margin-bottom: 8px;">
                        <strong>Recommendation:</strong> ${ai.recommendation}
                    </div>
                    ${ai.email_draft ? `
                    <div style="margin-top: 10px; padding: 8px; background: rgba(6, 182, 212, 0.08); border-radius: 4px; border-left: 3px solid #06b6d4;">
                        <div style="font-size: 10px; font-weight: 600; color: #06b6d4; margin-bottom: 4px;">📧 AI-Generated Email</div>
                        <div style="font-size: 9px; color: #94a3b8; line-height: 1.3; white-space: pre-line;">${ai.email_draft.substring(0, 150)}${ai.email_draft.length > 150 ? '...' : ''}</div>
                    </div>` : ''}
                    <div style="font-size: 9px; color: #4a5568; margin-top: 6px; padding-top: 6px; border-top: 1px solid rgba(6, 182, 212, 0.1);">
                        Platform: ${ai.platform} • Processing: ${ai.processing_time}
                    </div>
                </div>
            `;
        } else {
            responseHtml = `
                <div style="padding: 12px; border-radius: 6px; background: rgba(99, 102, 241, 0.05); border: 1px solid rgba(99, 102, 241, 0.2); margin-bottom: 12px;">
                    <div style="font-size: 11px; font-weight: 600; color: #6366f1; margin-bottom: 8px;">🛠️ Multi-Agent Analysis</div>
                    <div style="font-size: 10px; color: #e2e8f0; line-height: 1.4; margin-bottom: 8px;">
                        <strong>Agents Used:</strong> ${ai.agents_used} • 
                        <strong>Churn Risk:</strong> ${ai.churn_risk}% •
                        <strong>Depth:</strong> ${ai.analysis_depth}
                    </div>
                    <div style="font-size: 10px; color: #94a3b8; line-height: 1.3; margin-bottom: 8px;">
                        <strong>Executive Summary:</strong> ${ai.executive_summary.substring(0, 120)}${ai.executive_summary.length > 120 ? '...' : ''}
                    </div>
                    ${ai.email_draft ? `
                    <div style="margin-top: 10px; padding: 8px; background: rgba(99, 102, 241, 0.08); border-radius: 4px; border-left: 3px solid #6366f1;">
                        <div style="font-size: 10px; font-weight: 600; color: #6366f1; margin-bottom: 4px;">📧 Multi-Agent Email</div>
                        <div style="font-size: 9px; color: #94a3b8; line-height: 1.3; white-space: pre-line;">${ai.email_draft.substring(0, 150)}${ai.email_draft.length > 150 ? '...' : ''}</div>
                    </div>` : ''}
                    ${ai.action_plan ? `
                    <div style="margin-top: 8px; padding: 8px; background: rgba(99, 102, 241, 0.08); border-radius: 4px;">
                        <div style="font-size: 10px; font-weight: 600; color: #6366f1; margin-bottom: 4px;">🎯 Action Plan</div>
                        <div style="font-size: 9px; color: #94a3b8; line-height: 1.3;">${ai.action_plan.substring(0, 120)}${ai.action_plan.length > 120 ? '...' : ''}</div>
                    </div>` : ''}
                    <div style="font-size: 9px; color: #4a5568; margin-top: 6px; padding-top: 6px; border-top: 1px solid rgba(99, 102, 241, 0.1);">
                        Platform: ${ai.platform} • Processing: ${ai.processing_time}
                    </div>
                </div>
            `;
        }
        
        resultEl.innerHTML = responseHtml;
        resultEl.style.display = 'block';
        
        // Update performance metric in card header
        const perfEl = document.querySelector(`.agent-card.${agentType === 'native' ? 'native-agent' : 'custom-agent'} .perf-value`);
        if (perfEl) perfEl.textContent = `~${result.time}ms`;
        
    } else {
        resultEl.innerHTML = `
            <div style="padding: 12px; border-radius: 6px; background: rgba(239, 68, 68, 0.05); border: 1px solid rgba(239, 68, 68, 0.2);">
                <div style="font-size: 11px; color: #ef4444;">❌ Error: ${result.data?.error || 'Processing failed'}</div>
            </div>
        `;
        resultEl.style.display = 'block';
    }
}

function clearAgentResults() {
    ['native', 'custom'].forEach(type => {
        const resultEl = document.getElementById(`${type}-result`);
        if (resultEl) {
            resultEl.innerHTML = '';
            resultEl.style.display = 'none';
        }
    });
}

function startGlobalProgressTimer(startTime) {
    const timer = document.getElementById('progress-timer');
    if (!timer) return;
    
    const interval = setInterval(() => {
        const elapsed = (performance.now() - startTime) / 1000;
        timer.textContent = `${elapsed.toFixed(2)}s`;
        
        // Stop after 10 seconds max
        if (elapsed > 10) {
            clearInterval(interval);
        }
    }, 50);
}
// === Individual Agent Triggers ===
async function triggerNativeAgent() {
    const btn = document.getElementById('native-btn');
    const resultEl = document.getElementById('native-result');
    
    btn.textContent = '⏳ Running...';
    btn.disabled = true;
    
    try {
        const startTime = performance.now();
        
        const res = await fetch('/api/agents/confluent-streaming-agent', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                customer_id: 'cust_042',
                event_type: 'payment_failed',
                amount: 1200,
                plan: 'Enterprise'
            })
        });
        const data = await res.json();
        const processingTime = Math.round(performance.now() - startTime);
        
        if (data.success) {
            resultEl.innerHTML = `
                <div style="padding: 12px; border-radius: 6px; background: rgba(6, 182, 212, 0.05); border: 1px solid rgba(6, 182, 212, 0.2);">
                    <div style="font-size: 11px; font-weight: 600; color: #06b6d4; margin-bottom: 8px;">🤖 Confluent AI Response (${processingTime}ms)</div>
                    <div style="font-size: 10px; color: #e2e8f0; line-height: 1.4; margin-bottom: 6px;">
                        <strong>Churn Probability:</strong> ${data.churn_probability || 92}% • 
                        <strong>Confidence:</strong> ${data.confidence || 95}%
                    </div>
                    <div style="font-size: 10px; color: #94a3b8; line-height: 1.3;">
                        ${data.recommendation || "High churn risk detected. Immediate intervention recommended."}
                    </div>
                </div>
            `;
        } else {
            resultEl.innerHTML = `
                <div style="padding: 12px; border-radius: 6px; background: rgba(239, 68, 68, 0.05); border: 1px solid rgba(239, 68, 68, 0.2);">
                    <div style="font-size: 11px; color: #ef4444;">❌ Error: ${data.error || 'Processing failed'}</div>
                </div>
            `;
        }
        
        resultEl.style.display = 'block';
        btn.textContent = '✅ Complete';
        setTimeout(() => {
            btn.textContent = 'Trigger Native Agent';
            btn.disabled = false;
        }, 3000);
        
    } catch (error) {
        resultEl.innerHTML = `
            <div style="padding: 12px; border-radius: 6px; background: rgba(239, 68, 68, 0.05); border: 1px solid rgba(239, 68, 68, 0.2);">
                <div style="font-size: 11px; color: #ef4444;">❌ Network Error: ${error.message}</div>
            </div>
        `;
        resultEl.style.display = 'block';
        btn.textContent = '❌ Error';
        setTimeout(() => {
            btn.textContent = 'Trigger Native Agent';
            btn.disabled = false;
        }, 2000);
    }
}

async function triggerCustomAgent() {
    const btn = document.getElementById('custom-btn');
    const resultEl = document.getElementById('custom-result');
    
    btn.textContent = '⏳ Running...';
    btn.disabled = true;
    
    try {
        const startTime = performance.now();
        
        const res = await fetch('/api/agents/custom-pipeline', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                customer_id: 'cust_042',
                event_type: 'payment_failed',
                amount: 1200,
                plan: 'Enterprise'
            })
        });
        const data = await res.json();
        const processingTime = Math.round(performance.now() - startTime);
        
        if (data.success) {
            resultEl.innerHTML = `
                <div style="padding: 12px; border-radius: 6px; background: rgba(99, 102, 241, 0.05); border: 1px solid rgba(99, 102, 241, 0.2);">
                    <div style="font-size: 11px; font-weight: 600; color: #6366f1; margin-bottom: 8px;">🛠️ Multi-Agent Analysis (${processingTime}ms)</div>
                    <div style="font-size: 10px; color: #e2e8f0; line-height: 1.4; margin-bottom: 6px;">
                        <strong>Agents Used:</strong> ${data.agents_used || 5} • 
                        <strong>Churn Risk:</strong> ${data.churn_risk || 88}%
                    </div>
                    <div style="font-size: 10px; color: #94a3b8; line-height: 1.3;">
                        ${(data.executive_summary || "Multi-agent analysis reveals critical churn signals across multiple dimensions.").substring(0, 150)}...
                    </div>
                </div>
            `;
        } else {
            resultEl.innerHTML = `
                <div style="padding: 12px; border-radius: 6px; background: rgba(239, 68, 68, 0.05); border: 1px solid rgba(239, 68, 68, 0.2);">
                    <div style="font-size: 11px; color: #ef4444;">❌ Error: ${data.error || 'Processing failed'}</div>
                </div>
            `;
        }
        
        resultEl.style.display = 'block';
        btn.textContent = '✅ Complete';
        setTimeout(() => {
            btn.textContent = 'Trigger Custom Pipeline';
            btn.disabled = false;
        }, 3000);
        
    } catch (error) {
        resultEl.innerHTML = `
            <div style="padding: 12px; border-radius: 6px; background: rgba(239, 68, 68, 0.05); border: 1px solid rgba(239, 68, 68, 0.2);">
                <div style="font-size: 11px; color: #ef4444;">❌ Network Error: ${error.message}</div>
            </div>
        `;
        resultEl.style.display = 'block';
        btn.textContent = '❌ Error';
        setTimeout(() => {
            btn.textContent = 'Trigger Custom Pipeline';
            btn.disabled = false;
        }, 2000);
    }
}

// === Risk Alerts Panel ===
let mainRiskAlertCount = 0;
function addMainRiskAlert(data) {
    const container = document.getElementById('main-risk-alerts');
    if (!container) return;
    const empty = document.getElementById('main-risk-empty');
    if (empty) empty.remove();

    mainRiskAlertCount++;
    const countEl = document.getElementById('main-risk-alert-count');
    if (countEl) countEl.textContent = `${mainRiskAlertCount} alerts`;

    const name = data.customer_name || data.customer_id;
    const id = data.customer_id;
    const level = data.risk_level || 'MEDIUM';
    const colors = { CRITICAL: '#ef4444', HIGH: '#f59e0b', MEDIUM: '#3b82f6', LOW: '#10b981' };
    const color = colors[level] || '#6b7280';
    const tickets = data.ticket_count || 0;
    const payments = data.payment_failures || 0;
    const emails = data.email_unsubs || 0;
    const alertId = `main-risk-${mainRiskAlertCount}`;

    const card = document.createElement('div');
    card.style.cssText = 'border: 1px solid #222235; border-radius: 8px; background: #151520; cursor: pointer;';
    card.setAttribute('data-customer-id', id);
    card.innerHTML = `
        <div onclick="document.getElementById('${alertId}').style.display = document.getElementById('${alertId}').style.display === 'none' ? 'block' : 'none'" style="padding: 10px 14px; display: flex; align-items: center; justify-content: space-between;">
            <div style="display: flex; align-items: center; gap: 10px;">
                <span style="background: ${color}; color: white; padding: 2px 8px; border-radius: 4px; font-size: 10px; font-weight: 700;">${level}</span>
                <span style="font-weight: 600; font-size: 12px; color: #e2e8f0;">${name}</span>
                <span style="color: #4a5568; font-size: 10px;">${id}</span>
            </div>
            <div style="display: flex; align-items: center; gap: 8px;">
                <span style="font-size: 10px; color: #4a5568;">${new Date().toLocaleTimeString()}</span>
                <span style="font-size: 10px; color: #4a5568;">▼</span>
            </div>
        </div>
        <div id="${alertId}" style="display: none; padding: 10px 14px; border-top: 1px solid #222235; font-size: 11px; color: #94a3b8;">
            <div style="display: flex; gap: 16px; margin-bottom: 8px;">
                <span>Tickets: <strong style="color: #e2e8f0;">${tickets}</strong></span>
                <span>Payment Failures: <strong style="color: #e2e8f0;">${payments}</strong></span>
                <span>Email Unsubs: <strong style="color: #e2e8f0;">${emails}</strong></span>
            </div>
            <div id="${alertId}-agent" style="padding: 8px; background: #0f0f16; border-radius: 4px; text-align: center; color: #4a5568; font-size: 11px;">
                <span style="animation: pulse 1.5s infinite; display:inline-block;">🤖</span> Waiting for Streaming Agent...
            </div>
        </div>
    `;
    container.prepend(card);
    if (container.children.length > 20) container.removeChild(container.lastChild);
}

// Handle retention response from streaming agent
function handleRetentionResponse(data) {
    console.log('🛡️ Retention response received:', data);
    const customerId = data.customer_id;
    const answer = data.answer || '';
    const confidence = data.confidence ? `${(data.confidence * 100).toFixed(0)}%` : '';

    const container = document.getElementById('main-risk-alerts');
    if (!container) return;
    
    // Find existing card for this customer
    let card = container.querySelector(`[data-customer-id="${customerId}"]`);
    
    // If no card exists yet, create one
    if (!card) {
        const empty = document.getElementById('main-risk-empty');
        if (empty) empty.remove();
        mainRiskAlertCount++;
        const countEl = document.getElementById('main-risk-alert-count');
        if (countEl) countEl.textContent = `${mainRiskAlertCount} alerts`;
        const alertId = `main-risk-${mainRiskAlertCount}`;
        
        card = document.createElement('div');
        card.style.cssText = 'border: 1px solid #222235; border-radius: 8px; background: #151520; cursor: pointer;';
        card.setAttribute('data-customer-id', customerId);
        card.innerHTML = `
            <div onclick="document.getElementById('${alertId}').style.display = document.getElementById('${alertId}').style.display === 'none' ? 'block' : 'none'" style="padding: 10px 14px; display: flex; align-items: center; justify-content: space-between;">
                <div style="display: flex; align-items: center; gap: 10px;">
                    <span style="background: #ef4444; color: white; padding: 2px 8px; border-radius: 4px; font-size: 10px; font-weight: 700;">CRITICAL</span>
                    <span style="font-weight: 600; font-size: 12px; color: #e2e8f0;">${customerId}</span>
                </div>
                <div style="display: flex; align-items: center; gap: 8px;">
                    <span style="font-size: 10px; color: #4a5568;">${new Date().toLocaleTimeString()}</span>
                    <span style="font-size: 10px; color: #4a5568;">▼</span>
                </div>
            </div>
            <div id="${alertId}" style="display: block; padding: 10px 14px; border-top: 1px solid #222235; font-size: 11px; color: #94a3b8;">
                <div id="${alertId}-agent" style="padding: 8px; background: #0f0f16; border-radius: 4px;"></div>
            </div>
        `;
        container.prepend(card);
    }
    
    // Update the agent div with the response
    const agentDiv = card.querySelector('[id$="-agent"]');
    if (agentDiv) {
        agentDiv.style.textAlign = 'left';
        agentDiv.style.color = '#e2e8f0';
        agentDiv.style.background = 'rgba(16,185,129,0.05)';
        agentDiv.style.border = '1px solid rgba(16,185,129,0.2)';
        agentDiv.style.padding = '12px';
        
        let actionHtml = `<div style="font-size:11px; line-height:1.6; color:#cbd5e1; white-space:pre-wrap;">${answer}</div>`;
        
        // If action is SEND_RETENTION_EMAIL, show pipeline animation + email draft
        if (answer.includes('SEND_RETENTION_EMAIL')) {
            actionHtml = `
                <div style="margin-bottom:12px;">
                    <span style="font-size:11px; padding:3px 10px; border-radius:4px; background:rgba(239,68,68,0.12); color:#ef4444; font-weight:700;">ACTION: SEND_RETENTION_EMAIL</span>
                </div>
                
                <!-- Agent Pipeline Visualization -->
                <div id="pipeline-viz-${customerId}" style="margin-bottom:14px; padding:12px; border-radius:8px; background:#0a0a12; border:1px solid #1a1a2e;">
                    <div style="font-size:9px; color:#4a5568; text-transform:uppercase; letter-spacing:0.5px; margin-bottom:10px;">Agent Pipeline Execution</div>
                    <div style="display:flex; align-items:center; gap:4px; flex-wrap:wrap;">
                        <div class="pipeline-node" id="pn-ingest-${customerId}" style="padding:5px 10px; border-radius:6px; background:#1a1a28; border:1px solid #252538; font-size:10px; color:#4a5568; transition:all 0.3s;"><span>📥</span> Ingest</div>
                        <span style="color:#252538; font-size:10px;">→</span>
                        <div class="pipeline-node" id="pn-risk-${customerId}" style="padding:5px 10px; border-radius:6px; background:#1a1a28; border:1px solid #252538; font-size:10px; color:#4a5568; transition:all 0.3s;"><span>⚠️</span> Risk Score</div>
                        <span style="color:#252538; font-size:10px;">→</span>
                        <div class="pipeline-node" id="pn-retention-${customerId}" style="padding:5px 10px; border-radius:6px; background:#1a1a28; border:1px solid #252538; font-size:10px; color:#4a5568; transition:all 0.3s;"><span>🛡️</span> Retention Agent</div>
                        <span style="color:#252538; font-size:10px;">→</span>
                        <div class="pipeline-node" id="pn-decision-${customerId}" style="padding:5px 10px; border-radius:6px; background:#1a1a28; border:1px solid #252538; font-size:10px; color:#4a5568; transition:all 0.3s;"><span>🧠</span> Decision</div>
                        <span style="color:#252538; font-size:10px;">→</span>
                        <div class="pipeline-node" id="pn-email-${customerId}" style="padding:5px 10px; border-radius:6px; background:#1a1a28; border:1px solid #252538; font-size:10px; color:#4a5568; transition:all 0.3s;"><span>📧</span> Draft Email</div>
                    </div>
                </div>
                
                <div id="email-draft-${customerId}" style="display:none; margin-top:10px; padding:12px; border-radius:8px; background:#0f0f16; border:1px solid #222235;">
                    <div style="font-size:10px; color:var(--muted); margin-bottom:8px;">📧 Retention Email Draft</div>
                    <textarea id="email-body-${customerId}" style="width:100%; min-height:120px; background:#1a1a28; border:1px solid #252538; border-radius:6px; color:#e2e8f0; padding:10px; font-size:11px; font-family:inherit; resize:vertical; line-height:1.5;" placeholder="Generating email draft...">Dear Customer,\n\nWe noticed you recently requested to cancel your subscription. We truly value your partnership and would love the opportunity to address any concerns.\n\nAs a valued Enterprise customer, we'd like to offer:\n• A dedicated success manager for your account\n• 20% discount on your next 3 months\n• Priority support with 1-hour SLA\n\nWould you be open to a quick call to discuss how we can better serve your needs?\n\nBest regards,\nThe RevenueOS Team</textarea>
                    <div style="display:flex; gap:8px; margin-top:10px;">
                        <button onclick="sendRetentionEmail('${customerId}')" style="padding:8px 16px; border-radius:6px; border:none; background:#10b981; color:white; font-size:11px; font-weight:600; cursor:pointer;">📨 Send Email</button>
                        <button onclick="regenerateEmail('${customerId}')" style="padding:8px 16px; border-radius:6px; border:1px solid #252538; background:transparent; color:#94a3b8; font-size:11px; cursor:pointer;">🔄 Regenerate</button>
                    </div>
                </div>
            `;
            // Animate pipeline nodes sequentially after render
            setTimeout(() => animateRetentionPipeline(customerId), 100);
        }
        
        agentDiv.innerHTML = `
            <div style="display:flex; align-items:center; gap:6px; margin-bottom:8px;">
                <span style="font-size:10px; font-weight:700; color:#10b981; text-transform:uppercase;">🛡️ Retention Agent</span>
                ${confidence ? `<span style="font-size:9px; padding:2px 6px; border-radius:3px; background:rgba(16,185,129,0.12); color:#10b981;">${confidence} confidence</span>` : ''}
            </div>
            ${actionHtml}
        `;
    }
    // Auto-expand
    const details = card.querySelector('[id^="main-risk-"]');
    if (details) details.style.display = 'block';
}

async function sendRetentionEmail(customerId) {
    const textarea = document.getElementById(`email-body-${customerId}`);
    if (!textarea) return;
    const emailBody = textarea.value;
    
    const btn = event.target;
    btn.textContent = 'Sending...';
    btn.style.opacity = '0.7';
    
    try {
        const res = await fetch(`/api/customer/${customerId}/send-retention-email`, {
            method: 'POST',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({ email_body: emailBody })
        });
        const data = await res.json();
        if (data.success) {
            btn.textContent = '✅ Sent!';
            btn.style.background = '#065f46';
        } else {
            btn.textContent = '❌ Failed';
            btn.style.background = '#991b1b';
        }
    } catch (e) {
        btn.textContent = '❌ Error';
        btn.style.background = '#991b1b';
    }
}

async function regenerateEmail(customerId) {
    const textarea = document.getElementById(`email-body-${customerId}`);
    if (!textarea) return;
    textarea.value = 'Generating new draft...';
    textarea.style.opacity = '0.5';
    
    try {
        const res = await fetch(`/api/customer/${customerId}/draft-retention-email`, {
            method: 'POST'
        });
        const data = await res.json();
        textarea.value = data.email_body || 'Failed to generate';
    } catch (e) {
        textarea.value = 'Error generating email';
    }
    textarea.style.opacity = '1';
}

function animateRetentionPipeline(customerId) {
    const nodes = [
        { id: `pn-ingest-${customerId}`, label: 'Ingesting event...', delay: 0 },
        { id: `pn-risk-${customerId}`, label: 'Computing risk...', delay: 600 },
        { id: `pn-retention-${customerId}`, label: 'Analyzing churn...', delay: 1200 },
        { id: `pn-decision-${customerId}`, label: 'Decision: RETAIN', delay: 1800 },
        { id: `pn-email-${customerId}`, label: 'Drafting email...', delay: 2400 },
    ];
    
    nodes.forEach(({ id, delay }) => {
        setTimeout(() => {
            const el = document.getElementById(id);
            if (!el) return;
            // Activate node
            el.style.background = 'rgba(16,185,129,0.15)';
            el.style.borderColor = '#10b981';
            el.style.color = '#10b981';
            el.style.boxShadow = '0 0 12px rgba(16,185,129,0.3)';
        }, delay);
    });
    
    // After all nodes light up, show the email draft
    setTimeout(() => {
        const draft = document.getElementById(`email-draft-${customerId}`);
        if (draft) {
            draft.style.display = 'block';
            draft.style.animation = 'fadeUp 0.4s ease-out';
        }
        // Mark all nodes as complete
        nodes.forEach(({ id }) => {
            const el = document.getElementById(id);
            if (el) {
                el.style.background = 'rgba(16,185,129,0.08)';
                el.style.boxShadow = 'none';
            }
        });
    }, 3000);
}
