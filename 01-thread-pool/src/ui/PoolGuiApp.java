package ui;

import threadpool.CustomThreadPool;
import threadpool.DistributionStrategy;
import threadpool.PoolLogger;
import threadpool.RejectedExecutionHandler;
import threadpool.RejectionPolicies;

import javax.swing.BorderFactory;
import javax.swing.Box;
import javax.swing.BoxLayout;
import javax.swing.JButton;
import javax.swing.JCheckBox;
import javax.swing.JComboBox;
import javax.swing.JComponent;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JSpinner;
import javax.swing.JSplitPane;
import javax.swing.JTextArea;
import javax.swing.SpinnerNumberModel;
import javax.swing.SwingUtilities;
import javax.swing.Timer;
import javax.swing.ToolTipManager;
import javax.swing.UIManager;
import javax.swing.border.TitledBorder;
import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Component;
import java.awt.Dimension;
import java.awt.FlowLayout;
import java.awt.Font;
import java.awt.Graphics;
import java.awt.GridLayout;
import java.awt.Insets;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class PoolGuiApp {

    private volatile CustomThreadPool pool;
    private final AtomicInteger taskSeq = new AtomicInteger(0);

    private final JSpinner coreSpin = intSpinner(2, 0, 1000);
    private final JSpinner maxSpin = intSpinner(4, 1, 1000);
    private final JSpinner keepAliveSpin = intSpinner(5, 0, 3600);
    private final JComboBox<TimeUnit> unitBox = new JComboBox<>(
            new TimeUnit[]{TimeUnit.SECONDS, TimeUnit.MILLISECONDS, TimeUnit.MINUTES});
    private final JSpinner queueSpin = intSpinner(5, 1, 100000);
    private final JSpinner minSpareSpin = intSpinner(1, 0, 1000);
    private final JComboBox<String> policyBox = new JComboBox<>(
            new String[]{"AbortPolicy", "CallerRunsPolicy", "DiscardPolicy"});
    private final JComboBox<DistributionStrategy> strategyBox =
            new JComboBox<>(DistributionStrategy.values());

    private final JSpinner taskCountSpin = intSpinner(10, 1, 100000);
    private final JSpinner taskDurSpin = intSpinner(500, 0, 60000);

    private final JButton createBtn = new JButton("Создать пул");
    private final JButton submitBtn = new JButton("Отправить задачи");
    private final JButton shutdownBtn = new JButton("shutdown()");
    private final JButton shutdownNowBtn = new JButton("shutdownNow()");

    private final JLabel stateLbl = valueLabel("—");
    private final JLabel sizeLbl = valueLabel("0");
    private final JLabel activeLbl = valueLabel("0");
    private final JLabel queuedLbl = valueLabel("0");
    private final JLabel completedLbl = valueLabel("0");
    private final JLabel rejectedLbl = valueLabel("0");

    private final WorkersPanel workersPanel = new WorkersPanel();
    private final JTextArea logArea = new JTextArea();
    private final ConcurrentLinkedQueue<String> logBuffer = new ConcurrentLinkedQueue<>();
    private final JCheckBox loggingChk = new JCheckBox("Логирование", true);

    private static final int LOG_MAX_CHARS = 120_000;

    private static final String TIP_CORE = html(
            "<b>corePoolSize</b> — базовое (минимальное) число потоков.<br>"
            + "Эти потоки пул держит даже без нагрузки и НЕ завершает по таймауту простоя.");
    private static final String TIP_MAX = html(
            "<b>maxPoolSize</b> — максимальное число потоков.<br>"
            + "Когда очереди переполнены, пул дорастает до этого предела; дальше срабатывает политика отказа.");
    private static final String TIP_KEEPALIVE = html(
            "<b>keepAliveTime</b> — сколько времени «лишний» поток (сверх corePoolSize)<br>"
            + "может простаивать без задач, прежде чем сам завершится.");
    private static final String TIP_UNIT = html(
            "<b>timeUnit</b> — единица измерения keepAliveTime (секунды/миллисекунды/минуты).");
    private static final String TIP_QUEUE = html(
            "<b>queueSize</b> — ёмкость очереди КАЖДОГО воркера (модель «очередь на поток»).<br>"
            + "Суммарно в ожидании может стоять ≈ queueSize × число живых воркеров задач.");
    private static final String TIP_MINSPARE = html(
            "<b>minSpareThreads</b> — минимум свободных (не занятых задачей) потоков.<br>"
            + "Если свободных меньше — пул заранее создаёт новые воркеры (до maxPoolSize),<br>"
            + "чтобы всплеск нагрузки не ждал создания потока.");
    private static final String TIP_POLICY = html(
            "<b>Политика отказа</b> — что делать с задачей при перегрузке:<br>"
            + "• <b>AbortPolicy</b> — бросить RejectedExecutionException;<br>"
            + "• <b>CallerRunsPolicy</b> — выполнить задачу в вызывающем потоке (backpressure, без потерь);<br>"
            + "• <b>DiscardPolicy</b> — молча отбросить.");
    private static final String TIP_STRATEGY = html(
            "<b>Балансировка</b> — как раскладывать задачи по очередям воркеров:<br>"
            + "• <b>ROUND_ROBIN</b> — по кругу (#1, #2, #3, ...), дёшево и равномерно;<br>"
            + "• <b>LEAST_LOADED</b> — в самую короткую очередь, ровнее при задачах разной длительности.");
    private static final String TIP_TASKCOUNT = html(
            "<b>Сколько задач</b> отправить в пул за один клик «Отправить задачи».");
    private static final String TIP_TASKDUR = html(
            "<b>Длительность задачи</b> — сколько каждая задача «работает» (Thread.sleep), в миллисекундах.<br>"
            + "Так имитируется полезная нагрузка.");
    private static final String TIP_REJECTED = html(
            "<b>Отклонено политикой</b> — сколько раз пул не смог принять задачу в очередь (перегрузка)<br>"
            + "и вызвал политику отказа. Важно: это НЕ всегда потерянные задачи!<br>"
            + "• AbortPolicy — задача отклонена с исключением;<br>"
            + "• CallerRunsPolicy — задача всё равно выполнена, но в вызывающем потоке<br>"
            + "(поэтому в «Выполнено воркерами» она не попадает);<br>"
            + "• DiscardPolicy — задача отброшена.<br>"
            + "Проверка: <b>Выполнено воркерами + Отклонено = всего отправлено</b>.");

    public static void main(String[] args) {
        try {
            UIManager.setLookAndFeel(UIManager.getSystemLookAndFeelClassName());
        } catch (Exception ignored) {

        }
        SwingUtilities.invokeLater(() -> new PoolGuiApp().createAndShow());
    }

    private void createAndShow() {

        ToolTipManager.sharedInstance().setInitialDelay(250);
        ToolTipManager.sharedInstance().setDismissDelay(20_000);

        JFrame frame = new JFrame("CustomThreadPool — интерактивный стенд");
        frame.setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        frame.setLayout(new BorderLayout(8, 8));

        frame.add(buildLeftPanel(), BorderLayout.WEST);
        frame.add(buildCenter(), BorderLayout.CENTER);

        wireActions();

        PoolLogger.addListener(logBuffer::add);

        frame.addWindowListener(new java.awt.event.WindowAdapter() {
            @Override
            public void windowClosing(java.awt.event.WindowEvent e) {
                CustomThreadPool p = pool;
                if (p != null) {
                    p.shutdownNow();
                }
            }
        });

        new Timer(150, e -> refresh()).start();

        updateControlsEnabled();
        frame.setMinimumSize(new Dimension(1000, 640));
        frame.pack();
        frame.setLocationRelativeTo(null);
        frame.setVisible(true);
    }

    private JComponent buildLeftPanel() {
        JPanel left = new JPanel();
        left.setLayout(new BoxLayout(left, BoxLayout.Y_AXIS));
        left.setBorder(BorderFactory.createEmptyBorder(8, 8, 8, 8));
        left.add(buildConfigPanel());
        left.add(Box.createVerticalStrut(8));
        left.add(buildSubmitPanel());
        left.add(Box.createVerticalStrut(8));
        left.add(buildControlPanel());
        left.add(Box.createVerticalStrut(8));
        left.add(buildMetricsPanel());
        left.add(Box.createVerticalStrut(8));
        left.add(buildScenariosPanel());
        left.add(Box.createVerticalGlue());
        return left;
    }

    private JComponent buildConfigPanel() {
        JPanel p = titled(new JPanel(new GridLayout(0, 2, 6, 4)), "Параметры пула");
        p.add(labelWithInfo("corePoolSize", TIP_CORE));
        p.add(coreSpin);
        p.add(labelWithInfo("maxPoolSize", TIP_MAX));
        p.add(maxSpin);
        p.add(labelWithInfo("keepAliveTime", TIP_KEEPALIVE));
        p.add(keepAliveSpin);
        p.add(labelWithInfo("timeUnit", TIP_UNIT));
        p.add(unitBox);
        p.add(labelWithInfo("queueSize (на воркера)", TIP_QUEUE));
        p.add(queueSpin);
        p.add(labelWithInfo("minSpareThreads", TIP_MINSPARE));
        p.add(minSpareSpin);
        p.add(labelWithInfo("Политика отказа", TIP_POLICY));
        p.add(policyBox);
        p.add(labelWithInfo("Балансировка", TIP_STRATEGY));
        p.add(strategyBox);
        p.add(new JLabel());
        p.add(createBtn);
        capHeight(p);
        return p;
    }

    private JComponent buildScenariosPanel() {
        JPanel p = titled(new JPanel(new GridLayout(0, 1, 4, 4)), "Готовые сценарии");
        p.add(scenarioButton("1. Базовый прогон (RR, minSpare)",
                () -> runScenario(2, 4, 5, TimeUnit.SECONDS, 5, 1,
                        "AbortPolicy", DistributionStrategy.ROUND_ROBIN, 10, 400)));
        p.add(scenarioButton("2. Перегрузка → AbortPolicy (отказы)",
                () -> runScenario(1, 2, 1, TimeUnit.SECONDS, 2, 0,
                        "AbortPolicy", DistributionStrategy.ROUND_ROBIN, 20, 700)));
        p.add(scenarioButton("3. Перегрузка → CallerRuns (backpressure)",
                () -> runScenario(1, 2, 1, TimeUnit.SECONDS, 2, 0,
                        "CallerRunsPolicy", DistributionStrategy.LEAST_LOADED, 20, 300)));
        p.add(scenarioButton("4. Idle timeout (пул схлопывается)",
                () -> runScenario(1, 4, 1, TimeUnit.SECONDS, 1, 0,
                        "AbortPolicy", DistributionStrategy.ROUND_ROBIN, 8, 250)));
        p.add(scenarioButton("5. Долгие задачи → жми shutdownNow()",
                () -> runScenario(2, 2, 5, TimeUnit.SECONDS, 20, 0,
                        "AbortPolicy", DistributionStrategy.ROUND_ROBIN, 20, 2000)));
        capHeight(p);
        return p;
    }

    private JComponent buildSubmitPanel() {
        JPanel p = titled(new JPanel(new GridLayout(0, 2, 6, 4)), "Отправка задач");
        p.add(labelWithInfo("Сколько задач", TIP_TASKCOUNT));
        p.add(taskCountSpin);
        p.add(labelWithInfo("Длительность, мс", TIP_TASKDUR));
        p.add(taskDurSpin);
        p.add(new JLabel());
        p.add(submitBtn);
        capHeight(p);
        return p;
    }

    private JComponent buildControlPanel() {
        JPanel p = titled(new JPanel(new GridLayout(1, 2, 6, 4)), "Остановка");
        p.add(shutdownBtn);
        p.add(shutdownNowBtn);
        capHeight(p);
        return p;
    }

    private JComponent buildMetricsPanel() {
        JPanel p = titled(new JPanel(new GridLayout(0, 2, 6, 2)), "Метрики (live)");
        p.add(new JLabel("Состояние"));
        p.add(stateLbl);
        p.add(new JLabel("Потоков (poolSize)"));
        p.add(sizeLbl);
        p.add(new JLabel("Активных"));
        p.add(activeLbl);
        p.add(new JLabel("В очередях"));
        p.add(queuedLbl);
        p.add(new JLabel("Выполнено (воркерами)"));
        p.add(completedLbl);
        p.add(labelWithInfo("Отклонено политикой", TIP_REJECTED));
        p.add(rejectedLbl);
        capHeight(p);
        return p;
    }

    private JComponent buildCenter() {

        JScrollPane workersScroll = new JScrollPane(workersPanel);
        workersScroll.setBorder(new TitledBorder("Воркеры и их очереди"));

        logArea.setEditable(false);
        logArea.setFont(new Font(Font.MONOSPACED, Font.PLAIN, 12));
        JScrollPane logScroll = new JScrollPane(logArea);

        JPanel logPanel = new JPanel(new BorderLayout());
        logPanel.setBorder(new TitledBorder("Лог событий"));
        JPanel logBar = new JPanel(new BorderLayout());
        JButton clearBtn = new JButton("Очистить лог");
        clearBtn.addActionListener(e -> logArea.setText(""));
        logBar.add(loggingChk, BorderLayout.WEST);
        logBar.add(clearBtn, BorderLayout.EAST);
        logPanel.add(logBar, BorderLayout.NORTH);
        logPanel.add(logScroll, BorderLayout.CENTER);

        JSplitPane split = new JSplitPane(JSplitPane.VERTICAL_SPLIT, workersScroll, logPanel);
        split.setResizeWeight(0.55);
        split.setPreferredSize(new Dimension(720, 600));
        return split;
    }

    private void wireActions() {
        createBtn.addActionListener(e -> createPool());
        submitBtn.addActionListener(e ->
                submitTasks(intVal(taskCountSpin), intVal(taskDurSpin)));
        shutdownBtn.addActionListener(e -> {
            CustomThreadPool p = pool;
            if (p != null) {
                new Thread(p::shutdown, "ui-shutdown").start();
            }
        });
        shutdownNowBtn.addActionListener(e -> {
            CustomThreadPool p = pool;
            if (p != null) {
                new Thread(p::shutdownNow, "ui-shutdownNow").start();
            }
        });
        loggingChk.addActionListener(e -> PoolLogger.setEnabled(loggingChk.isSelected()));
    }

    private void createPool() {
        int core = intVal(coreSpin);
        int max = intVal(maxSpin);
        if (max < core || max < 1) {
            JOptionPane.showMessageDialog(null,
                    "maxPoolSize должен быть ≥ corePoolSize и ≥ 1",
                    "Некорректные параметры", JOptionPane.ERROR_MESSAGE);
            return;
        }
        int minSpare = intVal(minSpareSpin);
        if (minSpare > max) {
            JOptionPane.showMessageDialog(null,
                    "minSpareThreads не может превышать maxPoolSize",
                    "Некорректные параметры", JOptionPane.ERROR_MESSAGE);
            return;
        }

        CustomThreadPool old = pool;
        if (old != null && !old.isTerminated()) {
            old.shutdownNow();
        }

        pool = new CustomThreadPool(
                "GuiPool",
                core,
                max,
                intVal(keepAliveSpin),
                (TimeUnit) unitBox.getSelectedItem(),
                intVal(queueSpin),
                minSpare,
                policyFor((String) policyBox.getSelectedItem()),
                (DistributionStrategy) strategyBox.getSelectedItem());
        taskSeq.set(0);
        updateControlsEnabled();
    }

    private RejectedExecutionHandler policyFor(String name) {
        return switch (name) {
            case "CallerRunsPolicy" -> new RejectionPolicies.CallerRunsPolicy();
            case "DiscardPolicy" -> new RejectionPolicies.DiscardPolicy();
            default -> new RejectionPolicies.AbortPolicy();
        };
    }

    private void submitTasks(int count, int durMs) {
        CustomThreadPool p = pool;
        if (p == null) {
            JOptionPane.showMessageDialog(null, "Сначала создайте пул.",
                    "Нет пула", JOptionPane.WARNING_MESSAGE);
            return;
        }
        new Thread(() -> {
            int rejected = 0;
            for (int i = 0; i < count; i++) {
                String name = "task-" + taskSeq.incrementAndGet();
                try {
                    p.execute(new SleepTask(name, durMs));
                } catch (RejectedExecutionException ex) {
                    rejected++;
                }
            }
            if (rejected > 0) {
                PoolLogger.warn("[UI] submit done: %d задач отклонено из %d", rejected, count);
            } else {
                PoolLogger.info("[UI] submit done: все %d задач приняты", count);
            }
        }, "ui-submitter").start();
    }

    private void runScenario(int core, int max, int keepAlive, TimeUnit unit, int queue,
                             int minSpare, String policy, DistributionStrategy strategy,
                             int taskCount, int taskDur) {
        coreSpin.setValue(core);
        maxSpin.setValue(max);
        keepAliveSpin.setValue(keepAlive);
        unitBox.setSelectedItem(unit);
        queueSpin.setValue(queue);
        minSpareSpin.setValue(minSpare);
        policyBox.setSelectedItem(policy);
        strategyBox.setSelectedItem(strategy);
        taskCountSpin.setValue(taskCount);
        taskDurSpin.setValue(taskDur);

        createPool();
        submitTasks(taskCount, taskDur);
    }

    private void refresh() {
        CustomThreadPool p = pool;
        if (p != null) {
            stateLbl.setText(p.stateName());
            stateLbl.setForeground(stateColor(p.stateName()));
            sizeLbl.setText(p.getPoolSize() + " / " + p.getMaxPoolSize());
            activeLbl.setText(String.valueOf(p.getActiveCount()));
            queuedLbl.setText(String.valueOf(p.getQueuedTaskCount()));
            completedLbl.setText(String.valueOf(p.getCompletedTaskCount()));
            rejectedLbl.setText(String.valueOf(p.getRejectedTaskCount()));
            workersPanel.update(p.workerStats());
        }
        flushLog();
        updateControlsEnabled();
    }

    private void flushLog() {
        if (logBuffer.isEmpty()) {
            return;
        }
        StringBuilder sb = new StringBuilder();
        String line;
        while ((line = logBuffer.poll()) != null) {
            sb.append(line).append('\n');
        }
        logArea.append(sb.toString());

        int len = logArea.getDocument().getLength();
        if (len > LOG_MAX_CHARS) {
            try {
                logArea.getDocument().remove(0, len - LOG_MAX_CHARS);
            } catch (Exception ignored) {
            }
        }
        logArea.setCaretPosition(logArea.getDocument().getLength());
    }

    private void updateControlsEnabled() {
        CustomThreadPool p = pool;
        boolean alive = p != null && !p.isShutdown();
        submitBtn.setEnabled(alive);
        shutdownBtn.setEnabled(alive);
        shutdownNowBtn.setEnabled(p != null && !p.isTerminated());
    }

    private static Color stateColor(String state) {
        return switch (state) {
            case "RUNNING" -> new Color(0x1B7F2E);
            case "SHUTDOWN" -> new Color(0xB8860B);
            case "STOP" -> new Color(0xB22222);
            default -> Color.GRAY;
        };
    }

    static final class SleepTask implements Runnable {
        private final String name;
        private final long millis;

        SleepTask(String name, long millis) {
            this.name = name;
            this.millis = millis;
        }

        @Override
        public void run() {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                PoolLogger.warn("[task] %s interrupted", name);
            }
        }

        @Override
        public String toString() {
            return name;
        }
    }

    static final class WorkersPanel extends JPanel {
        private volatile List<CustomThreadPool.WorkerStat> stats = List.of();
        private static final int ROW_H = 34;
        private static final int CELL = 16;

        void update(List<CustomThreadPool.WorkerStat> snapshot) {
            this.stats = snapshot;
            int h = Math.max(120, snapshot.size() * ROW_H + 20);
            Dimension d = new Dimension(getWidth(), h);
            setPreferredSize(d);
            revalidate();
            repaint();
        }

        @Override
        protected void paintComponent(Graphics g) {
            super.paintComponent(g);
            List<CustomThreadPool.WorkerStat> snap = stats;
            int y = 18;
            g.setFont(getFont().deriveFont(Font.PLAIN, 12f));
            if (snap.isEmpty()) {
                g.setColor(Color.GRAY);
                g.drawString("Нет живых воркеров. Создайте пул и отправьте задачи.", 12, y + 10);
                return;
            }
            for (CustomThreadPool.WorkerStat w : snap) {
                int x = 12;

                g.setColor(w.busy() ? new Color(0x1B7F2E) : new Color(0xBDBDBD));
                g.fillOval(x, y, 12, 12);
                x += 20;
                g.setColor(Color.DARK_GRAY);
                String label = w.name() + "  (#" + w.id() + ", done=" + w.completed()
                        + ", " + (w.busy() ? "busy" : "idle") + ")";
                g.drawString(label, x, y + 11);

                int cy = y + 16;
                int cx = 32;
                for (int i = 0; i < w.queueCapacity(); i++) {
                    boolean filled = i < w.queueDepth();
                    g.setColor(filled ? new Color(0xE8821E) : new Color(0xEDEDED));
                    g.fillRect(cx, cy, CELL - 3, CELL - 6);
                    g.setColor(new Color(0xBBBBBB));
                    g.drawRect(cx, cy, CELL - 3, CELL - 6);
                    cx += CELL;
                }
                g.setColor(Color.GRAY);
                g.drawString(w.queueDepth() + "/" + w.queueCapacity(),
                        cx + 6, cy + CELL - 8);
                y += ROW_H;
            }
        }
    }

    private JButton scenarioButton(String text, Runnable action) {
        JButton b = new JButton(text);
        b.setHorizontalAlignment(JButton.LEFT);
        b.addActionListener(e -> action.run());
        return b;
    }

    private static JComponent labelWithInfo(String text, String tip) {
        JPanel row = new JPanel(new FlowLayout(FlowLayout.LEFT, 4, 0));
        row.setOpaque(false);
        JLabel label = new JLabel(text);
        label.setToolTipText(tip);
        row.add(label);
        row.add(infoButton(tip));
        return row;
    }

    private static JButton infoButton(String tip) {
        JButton b = new JButton("i");
        b.setMargin(new Insets(0, 0, 0, 0));
        b.setPreferredSize(new Dimension(18, 18));
        b.setFont(b.getFont().deriveFont(Font.BOLD, 11f));
        b.setForeground(new Color(0x1A5FB4));
        b.setFocusable(false);
        b.setToolTipText(tip);
        b.addActionListener(e -> JOptionPane.showMessageDialog(
                b, tip, "Описание параметра", JOptionPane.INFORMATION_MESSAGE));
        return b;
    }

    private static String html(String body) {
        return "<html><div style='width:320px'>" + body + "</div></html>";
    }

    private static JSpinner intSpinner(int value, int min, int max) {
        return new JSpinner(new SpinnerNumberModel(value, min, max, 1));
    }

    private static int intVal(JSpinner s) {
        return ((Number) s.getValue()).intValue();
    }

    private static JLabel valueLabel(String text) {
        JLabel l = new JLabel(text);
        l.setFont(l.getFont().deriveFont(Font.BOLD));
        return l;
    }

    private static <T extends JComponent> T titled(T c, String title) {
        c.setBorder(new TitledBorder(title));
        return c;
    }

    private static void capHeight(JComponent c) {
        c.setAlignmentX(Component.LEFT_ALIGNMENT);
        c.setMaximumSize(new Dimension(Integer.MAX_VALUE, c.getPreferredSize().height));
    }
}
